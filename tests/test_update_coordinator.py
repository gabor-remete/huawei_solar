"""Unit tests for HuaweiSolarUpdateCoordinator preemption and HuaweiSolarOptionsFlow."""

from __future__ import annotations

import asyncio
from datetime import timedelta
import logging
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
