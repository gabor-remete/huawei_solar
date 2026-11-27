"""Unit tests for HuaweiSolarUpdateCoordinator preemption and HuaweiSolarOptionsFlow."""

from __future__ import annotations

import asyncio
from datetime import timedelta
import logging
import struct
from typing import Any
import pytest
import voluptuous as vol

from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.helpers.update_coordinator import UpdateFailed
from huawei_solar import (
    ConnectionInterruptedException,
    ReadException,
    Result,
    register_names as rn,
)
from huawei_solar.modbus_pdu import (
    CompleteUploadPDU,
    StartFileUpload,
    StartFileUploadPDU,
    UploadFileFrame,
    UploadFileFramePDU,
)
from tmodbus.exceptions import ServerDeviceBusyError
from tmodbus.utils.crc import calculate_crc16

from conftest import load_component_module

const_mod = load_component_module("const")
scheduler_mod = load_component_module("scheduler")
uc_mod = load_component_module("update_coordinator")
cf_mod = load_component_module("config_flow")

ModbusPriority = scheduler_mod.ModbusPriority
ModbusPriorityScheduler = scheduler_mod.ModbusPriorityScheduler
HuaweiSolarUpdateCoordinator = uc_mod.HuaweiSolarUpdateCoordinator
HuaweiSolarOptimizerUpdateCoordinator = uc_mod.HuaweiSolarOptimizerUpdateCoordinator
HuaweiSolarOptionsFlow = cf_mod.HuaweiSolarOptionsFlow


class _FakeSUN2000Device:
    """Fake device simulating realistic multi-request Modbus latency."""

    serial_number = "FAKE_SN_001"

    def __init__(self) -> None:
        self.call_log: list[tuple[str, list[rn.RegisterName]]] = []
        self.first_inverter_chunk_started = asyncio.Event()
        self.allow_first_inverter_chunk_finish = asyncio.Event()
        self.raise_on_call: Exception | None = None
        self._in_flight = 0
        self.max_concurrent_calls = 0

    async def batch_update(
        self, register_names: list[rn.RegisterName]
    ) -> dict[rn.RegisterName, Result[Any]]:
        self._in_flight += 1
        self.max_concurrent_calls = max(self.max_concurrent_calls, self._in_flight)
        try:
            if self.raise_on_call is not None:
                raise self.raise_on_call

            is_meter = rn.POWER_METER_ACTIVE_POWER in register_names
            label = "meter" if is_meter else "inverter"
            self.call_log.append((label, list(register_names)))

            if label == "inverter" and not self.first_inverter_chunk_started.is_set():
                self.first_inverter_chunk_started.set()
                await self.allow_first_inverter_chunk_finish.wait()
            else:
                await asyncio.sleep(0.005)

            return {name: Result(idx, None) for idx, name in enumerate(register_names)}
        finally:
            self._in_flight -= 1

    async def get_latest_optimizer_history_data(self) -> dict[int, Any]:
        self._in_flight += 1
        self.max_concurrent_calls = max(self.max_concurrent_calls, self._in_flight)
        try:
            self.call_log.append(("optimizer", []))
            await asyncio.sleep(0.005)
            return {1: {"output_power": 300}}
        finally:
            self._in_flight -= 1


@pytest.mark.asyncio
async def test_meter_coordinator_preempts_multi_chunk_inverter_coordinator() -> None:
    """Power meter preempts right after the active inverter chunk, then inverter finishes all chunks."""
    hass = HomeAssistant()
    logger = logging.getLogger("test")
    scheduler = ModbusPriorityScheduler()
    device = _FakeSUN2000Device()

    inverter_regs = [
        rn.RATED_POWER,  # 30073 (chunk 1)
        rn.STATE_1,  # 32000 (chunk 2)
        rn.ACTIVE_POWER,  # 32080 (chunk 3)
        rn.NB_ONLINE_OPTIMIZERS,  # 37200 (chunk 4)
    ]
    meter_regs = [
        rn.POWER_METER_ACTIVE_POWER,
        rn.GRID_EXPORTED_ENERGY,
        rn.GRID_ACCUMULATED_ENERGY,
    ]

    inv_coord = HuaweiSolarUpdateCoordinator(
        hass,
        logger,
        device=device,
        name="inverter",
        update_interval=timedelta(seconds=30),
        scheduler=scheduler,
        priority=ModbusPriority.NORMAL,
    )
    inv_coord._contexts = [{"register_names": inverter_regs}]

    meter_coord = HuaweiSolarUpdateCoordinator(
        hass,
        logger,
        device=device,
        name="power_meter",
        update_interval=timedelta(seconds=5),
        scheduler=scheduler,
        priority=ModbusPriority.HIGH,
    )
    meter_coord._contexts = [{"register_names": meter_regs}]

    opt_coord = HuaweiSolarOptimizerUpdateCoordinator(
        hass,
        logger,
        device=device,
        optimizer_device_infos={},
        name="optimizer",
        update_interval=timedelta(minutes=5),
        scheduler=scheduler,
        priority=ModbusPriority.LOW,
    )

    inv_task = asyncio.create_task(inv_coord._async_update_data())
    await device.first_inverter_chunk_started.wait()

    # Queue LOW optimizer first, then HIGH meter while inverter chunk 1 is still in-flight
    opt_task = asyncio.create_task(opt_coord._async_update_data())
    await asyncio.sleep(0)
    meter_task = asyncio.create_task(meter_coord._async_update_data())
    await asyncio.sleep(0)

    # Now let inverter chunk 1 complete
    device.allow_first_inverter_chunk_finish.set()

    inv_result, meter_result, opt_result = await asyncio.gather(
        inv_task, meter_task, opt_task
    )

    # Never more than 1 Modbus request in-flight simultaneously
    assert device.max_concurrent_calls == 1

    # All registers returned cleanly after merging chunks
    assert set(inv_result.keys()) == set(inverter_regs)
    assert set(meter_result.keys()) == set(meter_regs)
    assert opt_result == {1: {"output_power": 300}}

    # Exact call sequence: chunk 1 -> METER preempts -> remaining inverter chunks -> LOW optimizer last
    labels = [label for label, _ in device.call_log]
    assert labels[0] == "inverter"
    assert labels[1] == "meter"
    assert labels[-1] == "optimizer"
    assert labels.count("inverter") >= 3


@pytest.mark.asyncio
async def test_coordinator_empty_registers_skips_modbus() -> None:
    """When no entities are enabled, coordinator returns {} without touching Modbus."""
    scheduler = ModbusPriorityScheduler()
    device = _FakeSUN2000Device()
    coord = HuaweiSolarUpdateCoordinator(
        HomeAssistant(),
        logging.getLogger("test"),
        device=device,
        name="empty",
        scheduler=scheduler,
        priority=ModbusPriority.NORMAL,
    )
    coord._contexts = []

    assert await coord._async_update_data() == {}
    assert device.call_log == []
    assert not scheduler.locked


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "exc",
    [
        TimeoutError("timed out"),
        ReadException("illegal address", modbus_exception_code=0x02),
        ConnectionInterruptedException("dropped"),
    ],
)
async def test_coordinator_errors_release_scheduler_and_raise_update_failed(
    exc: Exception,
) -> None:
    """Errors during a chunk release the scheduler and translate to UpdateFailed."""
    scheduler = ModbusPriorityScheduler()
    device = _FakeSUN2000Device()
    device.raise_on_call = exc

    coord = HuaweiSolarUpdateCoordinator(
        HomeAssistant(),
        logging.getLogger("test"),
        device=device,
        name="failing",
        scheduler=scheduler,
        priority=ModbusPriority.NORMAL,
    )
    coord._contexts = [{"register_names": [rn.ACTIVE_POWER]}]

    with pytest.raises(UpdateFailed):
        await coord._async_update_data()

    assert not scheduler.locked


@pytest.mark.asyncio
async def test_options_flow_defaults_validation_and_save() -> None:
    """Options flow shows defaults, validates bounds, and stores integer intervals."""
    entry = ConfigEntry(options={})
    flow = HuaweiSolarOptionsFlow()
    flow.config_entry = entry

    form = await flow.async_step_init()
    assert form["type"] == "form"
    assert form["step_id"] == "init"
    schema: vol.Schema = form["data_schema"]

    # Defaults evaluate to 30s for all three intervals
    validated_defaults = schema({})
    assert validated_defaults[const_mod.CONF_POWER_METER_UPDATE_INTERVAL] == 30
    assert validated_defaults[const_mod.CONF_INVERTER_UPDATE_INTERVAL] == 30
    assert validated_defaults[const_mod.CONF_ENERGY_STORAGE_UPDATE_INTERVAL] == 30

    # Valid 5s power meter interval passes schema validation
    validated_custom = schema(
        {
            const_mod.CONF_POWER_METER_UPDATE_INTERVAL: 5,
            const_mod.CONF_INVERTER_UPDATE_INTERVAL: 30,
            const_mod.CONF_ENERGY_STORAGE_UPDATE_INTERVAL: 30,
        }
    )
    result = await flow.async_step_init(validated_custom)
    assert result["type"] == "create_entry"
    assert result["data"] == {
        const_mod.CONF_POWER_METER_UPDATE_INTERVAL: 5,
        const_mod.CONF_INVERTER_UPDATE_INTERVAL: 30,
        const_mod.CONF_ENERGY_STORAGE_UPDATE_INTERVAL: 30,
    }

    # Out-of-range values are rejected
    with pytest.raises(vol.Invalid):
        schema(
            {
                const_mod.CONF_POWER_METER_UPDATE_INTERVAL: 1,
                const_mod.CONF_INVERTER_UPDATE_INTERVAL: 30,
                const_mod.CONF_ENERGY_STORAGE_UPDATE_INTERVAL: 30,
            }
        )
    with pytest.raises(vol.Invalid):
        schema(
            {
                const_mod.CONF_POWER_METER_UPDATE_INTERVAL: 5,
                const_mod.CONF_INVERTER_UPDATE_INTERVAL: 301,
                const_mod.CONF_ENERGY_STORAGE_UPDATE_INTERVAL: 30,
            }
        )


def _build_optimizer_file_bytes(
    *,
    num_units: int = 1,
    num_optimizers: int = 2,
    timestamp: int = 1795779300,
) -> bytes:
    """Build valid binary OptimizerRealTimeDataFile bytes for tests."""
    buf = bytearray(struct.pack("<4s8x", b"V100"))
    for unit_idx in range(num_units):
        buf.extend(
            struct.pack(
                "<i4xhh", timestamp - (unit_idx * 300), 0, num_optimizers
            )
        )
        for opt_idx in range(num_optimizers):
            buf.extend(
                struct.pack(
                    "<3hI6hI",
                    opt_idx + 1,  # optimizer_address
                    1500 + opt_idx * 100,  # output_power * 10
                    3800,  # voltage_to_ground * 10
                    0,  # alarm
                    400,  # output_voltage * 10
                    375,  # output_current * 100
                    390,  # input_voltage * 10
                    385,  # input_current * 100
                    320,  # temperature * 10
                    4,  # running_status = RUNNING
                    12345,  # accumulated_energy_yield * 1000
                )
            )
    return bytes(buf)


class _FakeClient:
    """Fake Modbus client executing FC 0x41 PDUs with concurrency tracking."""

    def __init__(self, device: _FakePreemptibleOptimizerDevice) -> None:
        self._device = device

    async def execute(self, pdu: Any) -> Any:
        return await self._device._execute_pdu(pdu)


class _FakePreemptibleOptimizerDevice:
    """Fake SUN2000 device supporting both FC 0x41 file PDUs and batch_update."""

    serial_number = "FAKE_SN_STAGE2"

    def __init__(
        self,
        file_bytes: bytes,
        *,
        frame_length: int = 40,
        bad_crc_when_preempted: bool = False,
        always_bad_crc: bool = False,
        error_on_pdu: type[Exception] | None = None,
    ) -> None:
        self.update_lock = asyncio.Lock()
        self.client = _FakeClient(self)
        self.primary_device = None
        self._file_bytes = file_bytes
        self._frame_length = frame_length
        self._frames = [
            file_bytes[i : i + frame_length]
            for i in range(0, len(file_bytes), frame_length)
        ]
        self._bad_crc_when_preempted = bad_crc_when_preempted
        self._always_bad_crc = always_bad_crc
        self._error_on_pdu = error_on_pdu
        self._saw_meter_during_session = False
        self._in_flight = 0
        self.max_concurrent_calls = 0
        self.call_log: list[str] = []
        self.atomic_calls = 0
        self.pause_events: dict[str, tuple[asyncio.Event, asyncio.Event]] = {}

    def add_pause(self, key: str) -> tuple[asyncio.Event, asyncio.Event]:
        """Pause inside `_execute_pdu` on the matching PDU label until released."""
        entered = asyncio.Event()
        release = asyncio.Event()
        self.pause_events[key] = (entered, release)
        return entered, release

    async def _maybe_pause(self, key: str) -> None:
        if key in self.pause_events:
            entered, release = self.pause_events[key]
            entered.set()
            await release.wait()

    async def get(self, name: rn.RegisterName) -> Result[Any]:
        async with self.update_lock:
            self._in_flight += 1
            self.max_concurrent_calls = max(
                self.max_concurrent_calls, self._in_flight
            )
            try:
                self.call_log.append(f"get:{name}")
                await asyncio.sleep(0)
                if name == rn.SYSTEM_TIME_RAW:
                    return Result(1795779334, None)
                return Result(0, None)
            finally:
                self._in_flight -= 1

    async def _execute_pdu(self, pdu: Any) -> Any:
        assert self.update_lock.locked()
        self._in_flight += 1
        self.max_concurrent_calls = max(self.max_concurrent_calls, self._in_flight)
        try:
            if isinstance(pdu, StartFileUploadPDU):
                self._saw_meter_during_session = False
                self.call_log.append("StartFileUpload")
                await self._maybe_pause("StartFileUpload")
                return StartFileUpload(
                    file_length=len(self._file_bytes),
                    data_frame_length=self._frame_length,
                    customised_data=b"",
                )
            if isinstance(pdu, UploadFileFramePDU):
                label = f"UploadFileFrame:{pdu.frame_no}"
                self.call_log.append(label)
                await self._maybe_pause(label)
                if (
                    self._error_on_pdu is not None
                    and pdu.frame_no >= 1
                    and self._saw_meter_during_session
                ):
                    raise self._error_on_pdu(0x41)
                return UploadFileFrame(
                    frame_no=pdu.frame_no,
                    frame_data=self._frames[pdu.frame_no],
                )
            if isinstance(pdu, CompleteUploadPDU):
                self.call_log.append("CompleteUpload")
                await self._maybe_pause("CompleteUpload")
                raw_crc = int.from_bytes(calculate_crc16(self._file_bytes))
                swapped = ((raw_crc << 8) & 0xFF00) | ((raw_crc >> 8) & 0x00FF)
                if self._always_bad_crc or (
                    self._bad_crc_when_preempted and self._saw_meter_during_session
                ):
                    swapped ^= 0xFFFF
                return swapped
            raise AssertionError(f"Unexpected PDU: {pdu!r}")
        finally:
            self._in_flight -= 1

    async def batch_update(
        self, register_names: list[rn.RegisterName]
    ) -> dict[rn.RegisterName, Result[Any]]:
        async with self.update_lock:
            self._in_flight += 1
            self.max_concurrent_calls = max(
                self.max_concurrent_calls, self._in_flight
            )
            try:
                is_meter = rn.POWER_METER_ACTIVE_POWER in register_names
                label = "meter" if is_meter else "inverter"
                if is_meter:
                    self._saw_meter_during_session = True
                self.call_log.append(label)
                await asyncio.sleep(0)
                return {
                    name: Result(idx, None) for idx, name in enumerate(register_names)
                }
            finally:
                self._in_flight -= 1

    async def get_latest_optimizer_history_data(self) -> dict[int, Any]:
        async with self.update_lock:
            self._in_flight += 1
            self.max_concurrent_calls = max(
                self.max_concurrent_calls, self._in_flight
            )
            try:
                self.atomic_calls += 1
                self.call_log.append("atomic_optimizer")
                await asyncio.sleep(0)
                return {1: {"output_power": 150.0}, 2: {"output_power": 160.0}}
            finally:
                self._in_flight -= 1


@pytest.mark.asyncio
async def test_meter_preempts_optimizer_file_download_between_frames_and_boundaries() -> None:
    """HIGH power meter polls preempt LOW optimizer FC 0x41 download after StartFileUpload and between frames."""
    hass = HomeAssistant()
    logger = logging.getLogger("test")
    scheduler = ModbusPriorityScheduler()
    file_bytes = _build_optimizer_file_bytes(num_units=2, num_optimizers=2)  # 140B -> 4 frames @ 40B
    device = _FakePreemptibleOptimizerDevice(file_bytes, frame_length=40)

    start_entered, start_release = device.add_pause("StartFileUpload")
    frame0_entered, frame0_release = device.add_pause("UploadFileFrame:0")

    opt_coord = HuaweiSolarOptimizerUpdateCoordinator(
        hass,
        logger,
        device=device,
        optimizer_device_infos={},
        name="optimizer",
        update_interval=timedelta(minutes=5),
        scheduler=scheduler,
        priority=ModbusPriority.LOW,
    )
    meter_coord = HuaweiSolarUpdateCoordinator(
        hass,
        logger,
        device=device,
        name="power_meter",
        update_interval=timedelta(seconds=5),
        scheduler=scheduler,
        priority=ModbusPriority.HIGH,
    )
    meter_coord._contexts = [
        {"register_names": [rn.POWER_METER_ACTIVE_POWER, rn.GRID_EXPORTED_ENERGY]}
    ]

    opt_task = asyncio.create_task(opt_coord._async_update_data())

    # 1. Queue meter poll #1 during StartFileUpload (boundary preemption)
    await start_entered.wait()
    meter_task_1 = asyncio.create_task(meter_coord._async_update_data())
    await asyncio.sleep(0)
    start_release.set()

    # 2. Queue meter poll #2 during UploadFileFrame:0 (mid-frame preemption)
    await frame0_entered.wait()
    meter_task_2 = asyncio.create_task(meter_coord._async_update_data())
    await asyncio.sleep(0)
    frame0_release.set()

    opt_result, meter_1, meter_2 = await asyncio.gather(
        opt_task, meter_task_1, meter_task_2
    )

    assert device.max_concurrent_calls == 1
    assert device.atomic_calls == 0
    assert set(opt_result.keys()) == {1, 2}
    assert opt_result[1].output_power == 150.0
    assert opt_result[2].output_power == 160.0
    assert rn.POWER_METER_ACTIVE_POWER in meter_1
    assert rn.POWER_METER_ACTIVE_POWER in meter_2
    assert device.call_log == [
        f"get:{rn.SYSTEM_TIME_RAW}",
        "StartFileUpload",
        "meter",
        "UploadFileFrame:0",
        "meter",
        "UploadFileFrame:1",
        "UploadFileFrame:2",
        "UploadFileFrame:3",
        "CompleteUpload",
    ]
    assert not scheduler.locked


@pytest.mark.asyncio
async def test_normal_waiter_does_not_preempt_active_optimizer_fc41_session() -> None:
    """NORMAL polls wait for CompleteUpload, while HIGH meter polls preempt mid-session."""
    hass = HomeAssistant()
    logger = logging.getLogger("test")
    scheduler = ModbusPriorityScheduler()
    file_bytes = _build_optimizer_file_bytes(num_units=2, num_optimizers=2)
    device = _FakePreemptibleOptimizerDevice(file_bytes, frame_length=40)

    frame0_entered, frame0_release = device.add_pause("UploadFileFrame:0")

    opt_coord = HuaweiSolarOptimizerUpdateCoordinator(
        hass,
        logger,
        device=device,
        optimizer_device_infos={},
        name="optimizer",
        scheduler=scheduler,
        priority=ModbusPriority.LOW,
    )
    inv_coord = HuaweiSolarUpdateCoordinator(
        hass,
        logger,
        device=device,
        name="inverter",
        scheduler=scheduler,
        priority=ModbusPriority.NORMAL,
    )
    inv_coord._contexts = [{"register_names": [rn.ACTIVE_POWER]}]

    meter_coord = HuaweiSolarUpdateCoordinator(
        hass,
        logger,
        device=device,
        name="power_meter",
        scheduler=scheduler,
        priority=ModbusPriority.HIGH,
    )
    meter_coord._contexts = [{"register_names": [rn.POWER_METER_ACTIVE_POWER]}]

    opt_task = asyncio.create_task(opt_coord._async_update_data())
    await frame0_entered.wait()

    inv_task = asyncio.create_task(inv_coord._async_update_data())
    meter_task = asyncio.create_task(meter_coord._async_update_data())
    await asyncio.sleep(0)
    frame0_release.set()

    await asyncio.gather(opt_task, inv_task, meter_task)

    assert device.max_concurrent_calls == 1
    assert device.call_log == [
        f"get:{rn.SYSTEM_TIME_RAW}",
        "StartFileUpload",
        "UploadFileFrame:0",
        "meter",
        "UploadFileFrame:1",
        "UploadFileFrame:2",
        "UploadFileFrame:3",
        "CompleteUpload",
        "inverter",
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "device_kwargs",
    [
        {"bad_crc_when_preempted": True},
        {"error_on_pdu": ServerDeviceBusyError},
    ],
)
async def test_optimizer_interleave_falls_back_to_atomic_on_preemption_error(
    device_kwargs: dict[str, Any],
) -> None:
    """On preemption-induced CRC mismatch or Modbus error, fall back and latch atomic mode."""
    hass = HomeAssistant()
    logger = logging.getLogger("test")
    scheduler = ModbusPriorityScheduler()
    file_bytes = _build_optimizer_file_bytes(num_units=2, num_optimizers=2)
    device = _FakePreemptibleOptimizerDevice(
        file_bytes, frame_length=40, **device_kwargs
    )

    frame0_entered, frame0_release = device.add_pause("UploadFileFrame:0")

    opt_coord = HuaweiSolarOptimizerUpdateCoordinator(
        hass,
        logger,
        device=device,
        optimizer_device_infos={},
        name="optimizer",
        scheduler=scheduler,
        priority=ModbusPriority.LOW,
    )
    meter_coord = HuaweiSolarUpdateCoordinator(
        hass,
        logger,
        device=device,
        name="power_meter",
        scheduler=scheduler,
        priority=ModbusPriority.HIGH,
    )
    meter_coord._contexts = [{"register_names": [rn.POWER_METER_ACTIVE_POWER]}]

    opt_task = asyncio.create_task(opt_coord._async_update_data())
    await frame0_entered.wait()
    meter_task = asyncio.create_task(meter_coord._async_update_data())
    await asyncio.sleep(0)
    frame0_release.set()

    opt_result, _ = await asyncio.gather(opt_task, meter_task)

    # Fallback succeeded immediately on the same poll and latched atomic mode
    assert opt_result == {1: {"output_power": 150.0}, 2: {"output_power": 160.0}}
    assert device.atomic_calls == 1
    assert opt_coord._interleave_supported is False

    # Subsequent polls go straight to atomic without issuing FC 0x41 PDUs
    log_len_before = len(device.call_log)
    await opt_coord._async_update_data()
    assert device.atomic_calls == 2
    assert device.call_log[log_len_before:] == ["atomic_optimizer"]
    assert not scheduler.locked


@pytest.mark.asyncio
async def test_optimizer_non_preempted_decode_error_does_not_disable_interleaving() -> None:
    """A CRC mismatch when no preemption occurred raises UpdateFailed and keeps interleaving enabled."""
    hass = HomeAssistant()
    logger = logging.getLogger("test")
    scheduler = ModbusPriorityScheduler()
    file_bytes = _build_optimizer_file_bytes(num_units=1, num_optimizers=2)
    device = _FakePreemptibleOptimizerDevice(
        file_bytes, frame_length=40, always_bad_crc=True
    )

    opt_coord = HuaweiSolarOptimizerUpdateCoordinator(
        hass,
        logger,
        device=device,
        optimizer_device_infos={},
        name="optimizer",
        scheduler=scheduler,
        priority=ModbusPriority.LOW,
    )

    with pytest.raises(UpdateFailed) as exc_info:
        await opt_coord._async_update_data()

    assert exc_info.value.retry_after == 5 * 60
    assert device.atomic_calls == 0
    assert opt_coord._interleave_supported is True
    assert not scheduler.locked
