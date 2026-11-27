"""Unit tests for ModbusPriorityScheduler and split_register_chunks."""

from __future__ import annotations

import asyncio
import pytest

from huawei_solar import register_names as rn
from huawei_solar.const import MAX_BATCHED_REGISTERS_COUNT, MAX_BATCHED_REGISTERS_GAP
from huawei_solar.register_client import RegisterAwareModbusClient
from huawei_solar.registers import REGISTERS

from conftest import load_component_module

scheduler_mod = load_component_module("scheduler")
ModbusPriority = scheduler_mod.ModbusPriority
ModbusPriorityScheduler = scheduler_mod.ModbusPriorityScheduler
split_register_chunks = scheduler_mod.split_register_chunks


@pytest.mark.asyncio
async def test_priority_ordering_and_fifo_within_tier() -> None:
    """HIGH jumps ahead of NORMAL and LOW; equal priorities preserve FIFO order."""
    scheduler = ModbusPriorityScheduler()
    order: list[str] = []
    started = asyncio.Event()
    release_holder = asyncio.Event()

    async def holder() -> None:
        async with scheduler.acquire(ModbusPriority.NORMAL):
            order.append("holder_start")
            started.set()
            await release_holder.wait()
            order.append("holder_end")

    async def worker(label: str, priority: ModbusPriority) -> None:
        async with scheduler.acquire(priority):
            order.append(label)

    holder_task = asyncio.create_task(holder())
    await started.wait()

    tasks = [
        asyncio.create_task(worker("low_1", ModbusPriority.LOW)),
        asyncio.create_task(worker("normal_1", ModbusPriority.NORMAL)),
        asyncio.create_task(worker("normal_2", ModbusPriority.NORMAL)),
        asyncio.create_task(worker("high_1", ModbusPriority.HIGH)),
        asyncio.create_task(worker("low_2", ModbusPriority.LOW)),
        asyncio.create_task(worker("high_2", ModbusPriority.HIGH)),
    ]
    # Let all workers enqueue on the scheduler
    await asyncio.sleep(0)
    assert scheduler.waiting_count == 6

    release_holder.set()
    await asyncio.gather(holder_task, *tasks)

    assert order == [
        "holder_start",
        "holder_end",
        "high_1",
        "high_2",
        "normal_1",
        "normal_2",
        "low_1",
        "low_2",
    ]
    assert not scheduler.locked
    assert scheduler.waiting_count == 0


@pytest.mark.asyncio
async def test_single_request_preemption_between_chunks() -> None:
    """A HIGH meter request preempts a 4-chunk NORMAL poll right after the in-flight chunk."""
    scheduler = ModbusPriorityScheduler()
    events: list[str] = []
    chunk1_started = asyncio.Event()
    meter_queued = asyncio.Event()

    async def multi_chunk_inverter_poll() -> None:
        for idx in range(1, 5):
            async with scheduler.acquire(ModbusPriority.NORMAL):
                events.append(f"inv_chunk_{idx}_start")
                if idx == 1:
                    chunk1_started.set()
                    await meter_queued.wait()
                await asyncio.sleep(0.01)
                events.append(f"inv_chunk_{idx}_end")

    async def power_meter_poll() -> None:
        await chunk1_started.wait()
        task = asyncio.create_task(_run_meter())
        await asyncio.sleep(0)
        meter_queued.set()
        await task

    async def _run_meter() -> None:
        async with scheduler.acquire(ModbusPriority.HIGH):
            events.append("meter_start")
            await asyncio.sleep(0.01)
            events.append("meter_end")

    await asyncio.gather(multi_chunk_inverter_poll(), power_meter_poll())

    assert events == [
        "inv_chunk_1_start",
        "inv_chunk_1_end",
        "meter_start",
        "meter_end",
        "inv_chunk_2_start",
        "inv_chunk_2_end",
        "inv_chunk_3_start",
        "inv_chunk_3_end",
        "inv_chunk_4_start",
        "inv_chunk_4_end",
    ]


@pytest.mark.asyncio
async def test_cancelled_waiter_does_not_deadlock() -> None:
    """Cancelling a queued waiter or a just-woken waiter passes the lock cleanly."""
    scheduler = ModbusPriorityScheduler()
    events: list[str] = []
    holder_acquired = asyncio.Event()
    release_holder = asyncio.Event()
    t_victim_handoff: asyncio.Task[None] | None = None

    async def holder() -> None:
        async with scheduler.acquire(ModbusPriority.NORMAL):
            holder_acquired.set()
            await release_holder.wait()
        # Cancel t_victim_handoff immediately after releasing (after its future
        # was resolved by _wake_next, before the event loop resumes it).
        assert t_victim_handoff is not None
        t_victim_handoff.cancel()

    async def victim(label: str) -> None:
        async with scheduler.acquire(ModbusPriority.HIGH):
            events.append(label)

    async def survivor() -> None:
        async with scheduler.acquire(ModbusPriority.LOW):
            events.append("survivor")

    t_holder = asyncio.create_task(holder())
    await holder_acquired.wait()

    t_victim_queued = asyncio.create_task(victim("victim_queued"))
    t_victim_handoff = asyncio.create_task(victim("victim_handoff"))
    t_survivor = asyncio.create_task(survivor())
    await asyncio.sleep(0)

    # Cancel first victim while still queued
    t_victim_queued.cancel()
    with pytest.raises(asyncio.CancelledError):
        await t_victim_queued

    release_holder.set()
    await t_holder
    with pytest.raises(asyncio.CancelledError):
        await t_victim_handoff

    await asyncio.wait_for(t_survivor, timeout=1.0)
    assert events == ["survivor"]
    assert not scheduler.locked


@pytest.mark.asyncio
async def test_paused_poll_resumes_ahead_of_later_normal_and_low_waiters() -> None:
    """After HIGH meter preempts a multi-chunk NORMAL poll, that same poll resumes before other NORMAL/LOW polls."""
    scheduler = ModbusPriorityScheduler()
    events: list[str] = []
    chunk1_started = asyncio.Event()
    others_queued = asyncio.Event()

    async def inverter_poll() -> None:
        async with scheduler.hold(ModbusPriority.NORMAL) as lease:
            for idx in range(1, 4):
                if idx > 1:
                    await lease.yield_if_higher_priority()
                events.append(f"inv_{idx}")
                if idx == 1:
                    chunk1_started.set()
                    await others_queued.wait()
                await asyncio.sleep(0.005)

    async def battery_poll() -> None:
        async with scheduler.acquire(ModbusPriority.NORMAL):
            events.append("battery")

    async def meter_poll() -> None:
        async with scheduler.acquire(ModbusPriority.HIGH):
            events.append("meter")

    async def optimizer_poll() -> None:
        async with scheduler.acquire(ModbusPriority.LOW):
            events.append("optimizer")

    t_inv = asyncio.create_task(inverter_poll())
    await chunk1_started.wait()

    t_opt = asyncio.create_task(optimizer_poll())
    t_bat = asyncio.create_task(battery_poll())
    t_meter = asyncio.create_task(meter_poll())
    await asyncio.sleep(0)
    others_queued.set()

    await asyncio.gather(t_inv, t_opt, t_bat, t_meter)
    assert events == ["inv_1", "meter", "inv_2", "inv_3", "battery", "optimizer"]
    assert not scheduler.locked


@pytest.mark.asyncio
async def test_exception_releases_scheduler() -> None:
    """Exceptions inside `acquire` always release the slot for subsequent waiters."""
    scheduler = ModbusPriorityScheduler()

    async def failing_task() -> None:
        async with scheduler.acquire(ModbusPriority.NORMAL):
            raise TimeoutError("simulated timeout")

    with pytest.raises(TimeoutError):
        await failing_task()

    assert not scheduler.locked

    ran = False
    async with scheduler.acquire(ModbusPriority.HIGH):
        ran = True
    assert ran
    assert not scheduler.locked


@pytest.mark.asyncio
async def test_starvation_guard_grants_lower_priority() -> None:
    """After max_consecutive_high grants, a waiting NORMAL task gets a turn."""
    scheduler = ModbusPriorityScheduler(max_consecutive_high=2)
    order: list[str] = []
    holder_acquired = asyncio.Event()
    release_holder = asyncio.Event()

    async def holder() -> None:
        async with scheduler.acquire(ModbusPriority.NORMAL):
            holder_acquired.set()
            await release_holder.wait()

    async def waiter(label: str, priority: ModbusPriority) -> None:
        async with scheduler.acquire(priority):
            order.append(label)

    t_holder = asyncio.create_task(holder())
    await holder_acquired.wait()

    tasks = [
        asyncio.create_task(waiter("high_1", ModbusPriority.HIGH)),
        asyncio.create_task(waiter("high_2", ModbusPriority.HIGH)),
        asyncio.create_task(waiter("high_3", ModbusPriority.HIGH)),
        asyncio.create_task(waiter("normal_1", ModbusPriority.NORMAL)),
    ]
    await asyncio.sleep(0)

    release_holder.set()
    await asyncio.gather(t_holder, *tasks)

    assert order == ["high_1", "high_2", "normal_1", "high_3"]


def _assert_chunks_valid(chunks: list[list[rn.RegisterName]]) -> None:
    """Verify every chunk obeys Huawei Solar single-PDU batching limits and struct encoding."""
    client = RegisterAwareModbusClient.__new__(RegisterAwareModbusClient)
    for chunk in chunks:
        assert len(chunk) >= 1
        defs = [REGISTERS[name] for name in chunk]
        span = (defs[-1].register + defs[-1].length - 1) - defs[0].register
        assert span <= MAX_BATCHED_REGISTERS_COUNT
        for prev, curr in zip(defs, defs[1:], strict=False):
            prev_end = prev.register + prev.length - 1
            assert curr.register > prev_end
            assert curr.register - prev_end < MAX_BATCHED_REGISTERS_GAP
        # Verify the real huawei_solar struct builder accepts the chunk as one request
        fmt = client._construct_struct_format(defs)
        assert fmt.startswith(">")


def test_power_meter_registers_fit_in_single_chunk() -> None:
    """All three-phase SUN2000 power meter registers fit into 1 single Modbus request."""
    three_phase_meter_regs = [
        rn.METER_STATUS,
        rn.GRID_A_VOLTAGE,
        rn.GRID_B_VOLTAGE,
        rn.GRID_C_VOLTAGE,
        rn.ACTIVE_GRID_A_CURRENT,
        rn.ACTIVE_GRID_B_CURRENT,
        rn.ACTIVE_GRID_C_CURRENT,
        rn.POWER_METER_ACTIVE_POWER,
        rn.POWER_METER_REACTIVE_POWER,
        rn.ACTIVE_GRID_POWER_FACTOR,
        rn.ACTIVE_GRID_FREQUENCY,
        rn.GRID_EXPORTED_ENERGY,
        rn.GRID_ACCUMULATED_ENERGY,
        rn.GRID_ACCUMULATED_REACTIVE_POWER,
        rn.ACTIVE_GRID_A_B_VOLTAGE,
        rn.ACTIVE_GRID_B_C_VOLTAGE,
        rn.ACTIVE_GRID_C_A_VOLTAGE,
        rn.ACTIVE_GRID_A_POWER,
        rn.ACTIVE_GRID_B_POWER,
        rn.ACTIVE_GRID_C_POWER,
    ]
    chunks = split_register_chunks(three_phase_meter_regs)
    assert len(chunks) == 1
    assert set(chunks[0]) == set(three_phase_meter_regs)
    _assert_chunks_valid(chunks)


def test_inverter_and_battery_registers_split_into_valid_single_pdu_chunks() -> None:
    """Disjoint inverter and battery registers split into valid single-PDU chunks."""
    inverter_regs = [
        rn.RATED_POWER,
        rn.STATE_1,
        rn.STATE_2,
        rn.ALARM_1,
        rn.ALARM_2,
        rn.ALARM_3,
        rn.PV_01_VOLTAGE,
        rn.PV_01_CURRENT,
        rn.INPUT_POWER,
        rn.ACTIVE_POWER,
        rn.EFFICIENCY,
        rn.DEVICE_STATUS,
        rn.ACCUMULATED_YIELD_ENERGY,
        rn.DAILY_YIELD_ENERGY,
        rn.NB_ONLINE_OPTIMIZERS,
    ]
    inverter_chunks = split_register_chunks(inverter_regs)
    assert len(inverter_chunks) >= 3
    assert {r for c in inverter_chunks for r in c} == set(inverter_regs)
    _assert_chunks_valid(inverter_chunks)

    battery_regs = [
        rn.STORAGE_STATE_OF_CAPACITY,
        rn.STORAGE_CHARGE_DISCHARGE_POWER,
        rn.STORAGE_TOTAL_CHARGE,
        rn.STORAGE_TOTAL_DISCHARGE,
        rn.STORAGE_CURRENT_DAY_CHARGE_CAPACITY,
        rn.STORAGE_UNIT_1_STATE_OF_CAPACITY,
        rn.STORAGE_UNIT_1_BATTERY_PACK_1_STATE_OF_CAPACITY,
        rn.STORAGE_UNIT_2_STATE_OF_CAPACITY,
    ]
    battery_chunks = split_register_chunks(battery_regs)
    assert len(battery_chunks) >= 3
    assert {r for c in battery_chunks for r in c} == set(battery_regs)
    _assert_chunks_valid(battery_chunks)


def test_split_register_chunks_empty_and_deduplication() -> None:
    """Empty input returns [] and duplicates are collapsed cleanly."""
    assert split_register_chunks([]) == []
    chunks = split_register_chunks(
        [rn.POWER_METER_ACTIVE_POWER, rn.POWER_METER_ACTIVE_POWER]
    )
    assert chunks == [[rn.POWER_METER_ACTIVE_POWER]]


@pytest.mark.asyncio
async def test_yield_if_higher_priority_return_value_and_max_waiter_priority() -> None:
    """yield_if_higher_priority returns whether it yielded and honors max_waiter_priority."""
    scheduler = ModbusPriorityScheduler()
    events: list[str] = []
    normal_waiter_queued = asyncio.Event()
    high_waiter_queued = asyncio.Event()

    async def low_worker() -> None:
        async with scheduler.hold(ModbusPriority.LOW) as lease:
            # No waiters queued -> False
            assert await lease.yield_if_higher_priority() is False

            normal_waiter_queued.set()
            await asyncio.sleep(0)
            # Only a NORMAL waiter is queued; filtering to HIGH must NOT yield
            assert (
                await lease.yield_if_higher_priority(
                    max_waiter_priority=ModbusPriority.HIGH
                )
                is False
            )
            events.append("low_before_high")

            high_waiter_queued.set()
            await asyncio.sleep(0)
            # Now a HIGH waiter is queued -> yields and returns True
            assert (
                await lease.yield_if_higher_priority(
                    max_waiter_priority=ModbusPriority.HIGH
                )
                is True
            )
            events.append("low_after_high")

    async def normal_worker() -> None:
        await normal_waiter_queued.wait()
        async with scheduler.acquire(ModbusPriority.NORMAL):
            events.append("normal")

    async def high_worker() -> None:
        await high_waiter_queued.wait()
        async with scheduler.acquire(ModbusPriority.HIGH):
            events.append("high")

    await asyncio.gather(low_worker(), normal_worker(), high_worker())

    assert events == ["low_before_high", "high", "low_after_high", "normal"]
    assert not scheduler.locked
