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

## Stage 2 (Planned) — Option C: Preempting Optimizer File Downloads & Extended Scope

The goal of Stage 2 is to achieve **strict 5-second power meter polling even during daytime multi-frame optimizer file transfers**, conditional on hardware verification.

### Step 1: Daytime Hardware Interleave Test
During daytime PV production (when optimizers are online and `OptimizerRealTimeDataFile` spans multiple frames), temporarily pause the Huawei Solar integration in Home Assistant (so only one TCP connection is open) and run:

```bash
.venv/bin/python scripts/test_optimizer_interleave.py \
    --host <INVERTER_OR_SDONGLE_IP> --port 502 --unit-id 1 \
    --username installer --password <PASSWORD>
```

The script performs a baseline optimizer download, then injects standard FC `0x03` power meter reads (`37100–37137`) every 2 frames mid-transfer and validates the final CRC-16 checksum and decoded optimizer records.

### Step 2: Implementation Path (Contingent on Test Results)
- **If the interleave test PASSES (CRC valid, no `ServerDeviceBusyError` / session reset)**:
  - Add frame-level preemption between `UploadFileFramePDU` frames while preserving single-connection safety:
    - Either implement a frame-yielding helper in the integration that coordinates with `ModbusPriorityScheduler` between individual `UploadFileFramePDU` frames, or contribute native priority/yielding support upstream to `wlcrs/huawei-solar-lib` / `wlcrs/tmodbus`.
  - Keep an automatic fallback to atomic optimizer downloads if a device/firmware returns an error or CRC mismatch during interleaved transfer.
- **If the interleave test FAILS (inverter firmware aborts FC `0x41` session on interleaved FC `0x03` reads)**:
  - Keep optimizer file transfers atomic (Stage 1 behavior) and optionally minimize impact by aligning optimizer reads right after a power meter tick or making the optimizer polling interval configurable.

### Optional Future Enhancements (Post-Stage 2)
- Extend `HIGH`-priority power meter scheduling beyond `SUN2000Device` to:
  - Standalone `MeterDevice` connected via `SmartLoggerDevice`.
  - Split `EMMADevice` built-in/external energy meter registers into a dedicated `HIGH`-priority coordinator.
- Consider fixed-rate scheduling (or drift compensation) for the power meter coordinator if sub-second cadence precision is desired beyond HA's default fixed-delay `DataUpdateCoordinator` scheduling.
