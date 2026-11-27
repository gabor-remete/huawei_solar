# Prioritized Power Meter Polling Architecture & Roadmap

## Problem Background

Huawei Solar devices (SUN2000 inverters, SDongles, EMMA, SmartLogger) support only **one active Modbus TCP/RTU connection** and **one in-flight Modbus request** at a time.

Inside `huawei-solar==3.2.4`, `HuaweiSolarDevice.update_lock` is a single FIFO `asyncio.Lock` shared across the primary device and all sub-devices, and it is held for the **entire** duration of `batch_update()` (which issues multiple sequential Modbus read requests for disjoint register ranges) as well as `read_file()` (multi-frame optimizer file transfers). As a result, a multi-request inverter, battery, configuration, or optimizer poll could monopolize the Modbus connection for several seconds and delay time-sensitive power meter updates.

---

## Stage 1 (Completed) — Option A: Connection-Wide Priority Scheduler + Single-Request Chunking + Options Flow

Stage 1 resolves contention across all register-based polls and interactive writes purely inside the Home Assistant integration using public `huawei-solar` APIs and keeping a **single Modbus connection**.

### Completed Changes

1. **Priority Scheduler & Single-Request Register Chunker (`scheduler.py`)**
   - Added `ModbusPriority` tiers:
     - `HIGH (0)`: `SUN2000Device` `power_meter_update_coordinator`
     - `NORMAL (1)`: Inverter `update_coordinator`, `energy_storage_update_coordinator`, non-SUN2000 `update_coordinator`s, and interactive `device.set()` / `device.get()` calls
     - `LOW (2)`: `configuration_update_coordinator`, `optimizer_update_coordinator`, and skipped sub-device retry probes
   - Added `ModbusPriorityScheduler` (one instance per config entry / physical Modbus connection) supporting:
     - `acquire(priority)` for single-request operations.
     - `hold(priority)` returning a `ModbusLease` with `await lease.yield_if_higher_priority()` for multi-chunk polls. When a `NORMAL` multi-chunk poll yields to a waiting `HIGH` power meter request, it re-enqueues with its **original sequence number**, ensuring the exact paused multi-request poll resumes immediately after the power meter completes (ahead of later-arriving `NORMAL` polls and `LOW` polls).
     - Strict lock ordering (`ModbusPriorityScheduler` → `device.update_lock` → `tmodbus` `_communication_lock`) with zero lock inversion.
     - Cancellation-safe handoff and starvation protection (`DEFAULT_MAX_CONSECUTIVE_HIGH = 3`).
   - Added `split_register_chunks()` using `huawei_solar.registers.REGISTERS` and `huawei_solar.const` (`MAX_BATCHED_REGISTERS_COUNT = 64`, `MAX_BATCHED_REGISTERS_GAP = 16`) so each `device.batch_update(chunk)` issues a single Modbus PDU and releases `device.update_lock` between chunks. All SUN2000 power meter registers (`37100–37137`) fit into **1 single chunk**.

2. **Coordinators, Setup & Interactive Writes (`update_coordinator.py`, `__init__.py`, `types.py`, `services.py`, `button.py`, `number.py`, `select.py`, `switch.py`)**
   - `HuaweiSolarUpdateCoordinator._async_update_data()` splits enabled registers into single-PDU chunks, holds a `ModbusLease`, and calls `await lease.yield_if_higher_priority()` between chunks before merging results atomically for Home Assistant entities.
   - `HuaweiSolarOptimizerUpdateCoordinator._async_update_data()` runs atomically at `ModbusPriority.LOW` in Stage 1 (avoiding interleaving FC `0x03` register reads inside an active Huawei FC `0x41` file-upload session until verified on live hardware).
   - Interactive entity writes (`button.py`, `number.py`, `select.py`, `switch.py`) and multi-write service calls (`services.py`) acquire `ModbusPriority.NORMAL` per register operation so power meter reads can preempt between individual writes.
   - Skipped sub-device probes in `__init__.py` run at `ModbusPriority.LOW`.

3. **Home Assistant Options Flow (`config_flow.py`, `const.py`, `strings.json`, `translations/en.json`)**
   - Added `HuaweiSolarOptionsFlow` (`ConfigFlow.async_get_options_flow`) exposing configurable SUN2000 polling intervals (in seconds):
     - `power_meter_update_interval`: `2–300`s (default `30`s)
     - `inverter_update_interval`: `5–300`s (default `30`s)
     - `energy_storage_update_interval`: `5–300`s (default `30`s)
   - Added an entry update listener (`_async_options_updated`) in `__init__.py` to reload the integration automatically when options are saved.

4. **Automated Tests, Live Verification & Diagnostic Script (`tests/`, `scripts/test_optimizer_interleave.py`)**
   - Added 15 async unit tests (`tests/test_scheduler.py`, `tests/test_update_coordinator.py`) covering priority ordering, FIFO within tier, single-request preemption, resuming the exact paused poll ahead of later `NORMAL`/`LOW` waiters, cancellation safety, exception lock release, starvation protection, real `huawei_solar.registers.REGISTERS` chunk validation, and Options Flow validation.
   - Verified on live Home Assistant debug logs (`128/128` power meter polls at `5.23s` median interval, `21/21` inverter polls) with confirmed mid-poll preemption between inverter chunk 2 and chunk 3 and zero errors.
   - Added standalone hardware diagnostic script `scripts/test_optimizer_interleave.py` for Stage 2 evaluation.

### Stage 1 Known Limitation (Accepted for Stage 1)
- Every 5 minutes, `HuaweiSolarOptimizerUpdateCoordinator` downloads optimizer telemetry via Huawei's multi-frame file upload protocol (FC `0x41`: `StartFileUploadPDU` → `N × UploadFileFramePDU` → `CompleteUploadPDU`). In Stage 1, this file download runs atomically at `LOW` priority, so during daytime PV production when the file spans multiple frames, a 5-second power meter poll may wait for the active optimizer download to finish before running.

---

## Stage 2 (Completed) — Option C: Preempting Optimizer File Downloads & Extended Scope

The goal of Stage 2 is to achieve **strict 5-second power meter polling even during daytime multi-frame optimizer file transfers**, conditional on hardware verification.

### Step 1: Daytime Hardware Interleave Test (Passed)
Verified on live `SUN2000-10KTL-M1` hardware (SN `TA2270137493`) using `scripts/test_optimizer_interleave.py`:
- **`mid-frame` (`6000s` window)**: `6 frames + 2 interleaved meter reads completed in 10.34s (CRC OK, 2 optimizers across 20 units)` → **PASS**
- **`boundary` (`600s` window)**: `1 frames + 2 interleaved meter reads completed in 5.51s (CRC OK, 2 optimizers across 2 units)` → **PASS** (interleaved FC `0x03` meter reads right after `StartFileUploadPDU` and right before `CompleteUploadPDU`)

### Step 2: Completed Changes
1. **Priority-Filtered Lease Yielding (`scheduler.py`)**:
   - Extended `ModbusLease.yield_if_higher_priority(max_waiter_priority=...)` and `ModbusPriorityScheduler._has_higher_priority_waiter(...)` to support filtering preemption by maximum waiter priority and returning `bool` indicating whether preemption occurred.
2. **Preemptive FC `0x41` Optimizer Transfers with Automatic Fallback (`update_coordinator.py`)**:
   - Updated `HuaweiSolarOptimizerUpdateCoordinator` to hold a `ModbusLease` (`LOW` priority) and execute `StartFileUploadPDU` → `N × UploadFileFramePDU` → `CompleteUploadPDU` while acquiring and releasing `device.update_lock` per individual PDU (strictly preserving `ModbusPriorityScheduler` → `device.update_lock` → `tmodbus` `_communication_lock`).
   - Yields to waiting `HIGH`-priority power meter requests (`max_waiter_priority=ModbusPriority.HIGH`) after `StartFileUploadPDU` and after every `UploadFileFramePDU`, without letting `NORMAL`-priority polls interrupt an active FC `0x41` session.
   - Supports `EMMADevice` system time (`EMMA_LOCAL_TIME`), `ensure_logged_in()`, and `PermissionDeniedError` retry via `device.get_latest_optimizer_history_data()`.
   - Automatically falls back to atomic `device.get_latest_optimizer_history_data()` and latches interleaving off (`_interleave_supported = False`) if a preemption-interleaved transfer fails with a CRC/decode error or Modbus error (while preserving normal `UpdateFailed(retry_after=300)` handling for non-preempted decode errors).
3. **Automated Tests (`tests/test_scheduler.py`, `tests/test_update_coordinator.py`)**:
   - Added unit tests covering `max_waiter_priority` filtering and `bool` return values, `HIGH` meter preemption after `StartFileUploadPDU` and between `UploadFileFramePDU` frames, keeping `NORMAL` waiters out of active FC `0x41` sessions, automatic fallback + latching on preemption-induced CRC/`ServerDeviceBusyError` failures, and preserving interleaving on non-preempted `DecodeError`.

---

## Stage 3 (Planned) — Upstream Consolidation into `huawei-solar-lib` (and Optional `tmodbus`)

### Goal
Replace the 3-layer lock stack (`ModbusPriorityScheduler` → `device.update_lock` → `tmodbus` `_communication_lock`) and eliminate ~500+ lines of Home Assistant workaround and duplication (`scheduler.py`, `split_register_chunks()`, and the mirrored FC `0x41` transfer loop in `update_coordinator.py`), leaving a minimal, upstream-ready Home Assistant integration diff.

### Planned Changes Across Repositories

1. **`wlcrs/huawei-solar-lib` (Primary)**
   - **Priority lock & lease (`device/base.py`)**:
     - Replace `HuaweiSolarDevice.update_lock` (`asyncio.Lock`) with `ModbusPriorityScheduler` (`ModbusPriority`: `HIGH`, `NORMAL`, `LOW`, starvation guard `DEFAULT_MAX_CONSECUTIVE_HIGH`, cancellation-safe handoff, `hold()` / `acquire()`, and `max_waiter_priority`-filtered `yield_if_higher_priority() -> bool`).
   - **Preemptive register batching (`device/base.py`)**:
     - Add `priority: ModbusPriority = ModbusPriority.NORMAL` to `batch_update()` and call `await lease.yield_if_higher_priority()` inside its existing chunking `while` loop (eliminating `split_register_chunks()` in HA).
   - **Preemptive FC `0x41` file transfers (`modbus_client.py`, `device/base.py`, `device/sun2000.py`)**:
     - Add `priority` support to `read_file()`, `get_file()`, and `get_latest_optimizer_history_data(..., priority=ModbusPriority.LOW)`.
     - Yield to `HIGH` waiters (`max_waiter_priority=ModbusPriority.HIGH`) after `StartFileUploadPDU` and after each `UploadFileFramePDU`, keeping `EMMA_LOCAL_TIME`, `ensure_logged_in()`, `PermissionDeniedError` retry, CRC-16 validation, and per-device latched atomic fallback in one place.
   - **Uniform priority coverage & lock ordering (`device/base.py`)**:
     - Accept `priority` on `get()` / `set()` and ensure `login()` and `heartbeat()` participate cleanly in the same scheduler with zero lock inversion.
   - **Upstream tests**:
     - Port the scheduler, chunk preemption, FC `0x41` preemption, and atomic fallback unit tests into `huawei-solar-lib`.

2. **`wlcrs/tmodbus` (Optional)**
   - Not strictly required for Stage 3 (`huawei-solar-lib` alone provides the full HA simplification).
   - Optional improvements if modifying `tmodbus` as well:
     - Host the generic `PriorityLock` / `PriorityLease` primitive in `tmodbus` so `huawei-solar-lib` reuses it directly.
     - Release `AsyncSmartTransport._communication_lock` between `tenacity` retry backoff sleeps in `async_smart.py` so a retrying `LOW`/`NORMAL` request does not block waiting `HIGH` power meter reads during backoff.

3. **`wlcrs/huawei_solar` (Home Assistant Integration Cleanup)**
   - Bump `huawei-solar` requirement in `manifest.json` (testing locally with an editable install of `huawei-solar-lib` first).
   - Remove `scheduler.py` and `tests/test_scheduler.py`.
   - Simplify `HuaweiSolarUpdateCoordinator._async_update_data()` to `await self.device.batch_update(list(register_names_set), priority=self.priority)` and `HuaweiSolarOptimizerUpdateCoordinator._async_update_data()` to `await self.device.get_latest_optimizer_history_data(priority=self.priority)`.
   - Remove scheduler plumbing from `__init__.py`, `types.py`, `services.py`, `button.py`, `number.py`, `select.py`, and `switch.py`.
   - Keep the Options Flow (`config_flow.py`, `const.py`, `strings.json`, `translations/en.json`) and coordinator priority configuration.

### Verification Plan
- Run the `huawei-solar-lib` (and optional `tmodbus`) unit test suite.
- Run the HA integration test suite (`tests/test_update_coordinator.py`) against the editable `huawei-solar-lib` package.
- Deploy to Home Assistant (using the `huawei-solar-deploy` skill) and verify `HIGH`-priority power meter polling cadence and preemption on live hardware logs.

---

### Optional Future Enhancements (Post-Stage 3)
- Extend `HIGH`-priority power meter scheduling beyond `SUN2000Device` to:
  - Standalone `MeterDevice` connected via `SmartLoggerDevice`.
  - Split `EMMADevice` built-in/external energy meter registers into a dedicated `HIGH`-priority coordinator.
- Consider fixed-rate scheduling (or drift compensation) for the power meter coordinator if sub-second cadence precision is desired beyond HA's default fixed-delay `DataUpdateCoordinator` scheduling.
