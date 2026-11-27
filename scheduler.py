"""Priority scheduler and single-request register chunker for Huawei Solar Modbus access."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Iterable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from enum import IntEnum
import heapq
import logging

from huawei_solar import RegisterName
from huawei_solar.const import MAX_BATCHED_REGISTERS_COUNT, MAX_BATCHED_REGISTERS_GAP
from huawei_solar.registers import REGISTERS

_LOGGER = logging.getLogger(__name__)

# Maximum consecutive HIGH-priority grants allowed while lower-priority waiters
# are queued before granting one lower-priority waiter to prevent starvation.
DEFAULT_MAX_CONSECUTIVE_HIGH = 3


class ModbusPriority(IntEnum):
    """Priority tiers for shared Modbus connection access (lower value = higher priority)."""

    HIGH = 0
    NORMAL = 1
    LOW = 2


@dataclass(slots=True)
class _Waiter:
    """Internal waiter entry for the priority heap."""

    priority: ModbusPriority
    seq: int
    future: asyncio.Future[None]
    cancelled: bool = False

    def __lt__(self, other: _Waiter) -> bool:
        """Order by priority first, then FIFO sequence number."""
        if self.priority != other.priority:
            return self.priority < other.priority
        return self.seq < other.seq


class ModbusLease:
    """Active lease returned by `ModbusPriorityScheduler.hold()`.

    Allows a multi-request poll to yield cleanly between single Modbus requests
    whenever a strictly higher-priority request is waiting, and then resume
    immediately after the higher-priority request completes.
    """

    def __init__(
        self,
        scheduler: ModbusPriorityScheduler,
        priority: ModbusPriority,
        seq: int,
    ) -> None:
        """Initialize an active lease."""
        self._scheduler = scheduler
        self._priority = priority
        self._seq = seq
        self.held = True

    async def yield_if_higher_priority(
        self,
        *,
        max_waiter_priority: ModbusPriority | None = None,
    ) -> bool:
        """Yield the Modbus slot if a strictly higher-priority waiter is queued.

        If a matching higher-priority request is waiting, this task re-enqueues
        itself with its original sequence number so it resumes ahead of
        later-arriving same-priority and lower-priority tasks once the
        higher-priority request finishes. When `max_waiter_priority` is set, the
        yielded lease resumes immediately after waiters at or above
        `max_waiter_priority` finish (ahead of lower-priority waiters).

        Returns True if the slot was yielded, False otherwise.
        """
        if not self.held:
            msg = "Cannot yield a ModbusLease that is not currently held"
            raise RuntimeError(msg)

        if not self._scheduler._has_higher_priority_waiter(
            self._priority, max_waiter_priority=max_waiter_priority
        ):
            return False

        requeue_priority = (
            ModbusPriority(max_waiter_priority + 1)
            if max_waiter_priority is not None
            and max_waiter_priority + 1 < self._priority
            else self._priority
        )

        self.held = False
        await self._scheduler._requeue_and_wait(requeue_priority, self._seq)
        self.held = True
        return True


class ModbusPriorityScheduler:
    """Connection-wide priority-aware async lock for a single Modbus transport.

    Only one coroutine holds the slot at a time (matching Huawei's single in-flight
    Modbus request constraint). Waiting coroutines are woken in strict priority
    order (HIGH -> NORMAL -> LOW) and FIFO within the same priority tier, with
    optional starvation protection so lower-priority tasks always make progress.
    """

    def __init__(
        self,
        *,
        max_consecutive_high: int = DEFAULT_MAX_CONSECUTIVE_HIGH,
    ) -> None:
        """Initialize the scheduler."""
        if max_consecutive_high < 1:
            msg = "max_consecutive_high must be >= 1"
            raise ValueError(msg)
        self._locked: bool = False
        self._waiters: list[_Waiter] = []
        self._seq: int = 0
        self._consecutive_high: int = 0
        self._max_consecutive_high: int = max_consecutive_high

    @property
    def locked(self) -> bool:
        """Return True if a request currently holds the Modbus slot."""
        return self._locked

    @property
    def waiting_count(self) -> int:
        """Return the number of active (non-cancelled) queued waiters."""
        return sum(
            1 for w in self._waiters if not w.cancelled and not w.future.done()
        )

    def _next_seq(self) -> int:
        self._seq += 1
        return self._seq

    def _has_lower_priority_waiter(self) -> bool:
        """Return True if any live NORMAL or LOW waiter is queued."""
        return any(
            not w.cancelled
            and not w.future.done()
            and w.priority > ModbusPriority.HIGH
            for w in self._waiters
        )

    def _has_higher_priority_waiter(
        self,
        priority: ModbusPriority,
        *,
        max_waiter_priority: ModbusPriority | None = None,
    ) -> bool:
        """Return True if any live waiter with strictly higher priority is queued."""
        while self._waiters and (
            self._waiters[0].cancelled or self._waiters[0].future.done()
        ):
            heapq.heappop(self._waiters)
        if not self._waiters:
            return False
        top_priority = self._waiters[0].priority
        return top_priority < priority and (
            max_waiter_priority is None or top_priority <= max_waiter_priority
        )

    def _pop_next_waiter(self) -> _Waiter | None:
        """Pop the next live waiter, enforcing starvation protection."""
        # Prune dead waiters from the top of the heap.
        while self._waiters and (
            self._waiters[0].cancelled or self._waiters[0].future.done()
        ):
            heapq.heappop(self._waiters)

        if not self._waiters:
            return None

        # Starvation guard: if HIGH has run consecutively up to the cap and a
        # lower-priority waiter is waiting, promote the best lower-priority waiter.
        if (
            self._waiters[0].priority == ModbusPriority.HIGH
            and self._consecutive_high >= self._max_consecutive_high
            and self._has_lower_priority_waiter()
        ):
            best_idx: int | None = None
            best_waiter: _Waiter | None = None
            for idx, waiter in enumerate(self._waiters):
                if (
                    waiter.cancelled
                    or waiter.future.done()
                    or waiter.priority == ModbusPriority.HIGH
                ):
                    continue
                if best_waiter is None or waiter < best_waiter:
                    best_waiter = waiter
                    best_idx = idx

            if best_idx is not None and best_waiter is not None:
                # Remove selected entry and restore heap invariant.
                self._waiters[best_idx] = self._waiters[-1]
                self._waiters.pop()
                if best_idx < len(self._waiters):
                    heapq.heapify(self._waiters)
                return best_waiter

        return heapq.heappop(self._waiters)

    def _wake_next(self) -> None:
        """Hand off the lock to the next live waiter, or mark unlocked."""
        while (waiter := self._pop_next_waiter()) is not None:
            if not waiter.future.done():
                if waiter.priority == ModbusPriority.HIGH:
                    self._consecutive_high += 1
                else:
                    self._consecutive_high = 0
                waiter.future.set_result(None)
                return

        self._locked = False
        self._consecutive_high = 0

    async def _wait_for_slot(self, priority: ModbusPriority, seq: int) -> None:
        """Enqueue on the priority heap and wait until handed the lock."""
        loop = asyncio.get_running_loop()
        future: asyncio.Future[None] = loop.create_future()
        waiter = _Waiter(priority=priority, seq=seq, future=future)
        heapq.heappush(self._waiters, waiter)

        try:
            await future
        except asyncio.CancelledError:
            waiter.cancelled = True
            if future.done() and not future.cancelled():
                # We were already handed the lock just before cancellation;
                # pass it onward immediately so waiters cannot deadlock.
                self._wake_next()
            raise

    async def _requeue_and_wait(self, priority: ModbusPriority, seq: int) -> None:
        """Push self back into the priority queue, wake the highest-priority waiter, and wait."""
        loop = asyncio.get_running_loop()
        future: asyncio.Future[None] = loop.create_future()
        waiter = _Waiter(priority=priority, seq=seq, future=future)
        heapq.heappush(self._waiters, waiter)
        self._wake_next()

        try:
            await future
        except asyncio.CancelledError:
            waiter.cancelled = True
            if future.done() and not future.cancelled():
                self._wake_next()
            raise

    @asynccontextmanager
    async def hold(
        self, priority: ModbusPriority = ModbusPriority.NORMAL
    ) -> AsyncIterator[ModbusLease]:
        """Acquire a lease suitable for multi-request polls with higher-priority preemption."""
        seq = self._next_seq()
        if not self._locked:
            self._locked = True
            self._consecutive_high = 1 if priority == ModbusPriority.HIGH else 0
        else:
            await self._wait_for_slot(priority, seq)

        lease = ModbusLease(self, priority, seq)
        try:
            yield lease
        finally:
            if lease.held:
                lease.held = False
                self._wake_next()

    @asynccontextmanager
    async def acquire(
        self, priority: ModbusPriority = ModbusPriority.NORMAL
    ) -> AsyncIterator[None]:
        """Acquire the Modbus slot for a single request with the given priority."""
        async with self.hold(priority):
            yield


@dataclass(frozen=True, slots=True)
class _RegisterSpan:
    """Address span for a single named Modbus register."""

    name: RegisterName
    start: int
    end: int


def split_register_chunks(
    register_names: Iterable[RegisterName],
    *,
    max_registers_count: int = MAX_BATCHED_REGISTERS_COUNT,
    max_registers_gap: int = MAX_BATCHED_REGISTERS_GAP,
) -> list[list[RegisterName]]:
    """Partition register names into single-Modbus-request contiguous chunks.

    Mirrors `HuaweiSolarDevice.batch_update`'s grouping rules so that calling
    `device.batch_update(chunk)` on each returned chunk issues exactly one
    Modbus read request (allowing higher-priority polls to preempt between chunks).
    """
    unique_names = list(dict.fromkeys(register_names))
    if not unique_names:
        return []

    spans: list[_RegisterSpan] = []
    unknown: list[RegisterName] = []

    for name in unique_names:
        reg = REGISTERS.get(name)
        if reg is None:
            _LOGGER.warning("Unknown register name encountered during chunking: %s", name)
            unknown.append(name)
            continue
        spans.append(
            _RegisterSpan(
                name=name,
                start=reg.register,
                end=reg.register + reg.length - 1,
            )
        )

    spans.sort(key=lambda span: (span.start, span.end, str(span.name)))

    chunks: list[list[RegisterName]] = []
    first_idx = 0

    while first_idx < len(spans):
        last_idx = first_idx
        while (
            last_idx + 1 < len(spans)
            and spans[last_idx + 1].start > spans[last_idx].end
            and spans[last_idx + 1].end - spans[first_idx].start <= max_registers_count
            and spans[last_idx + 1].start - spans[last_idx].end < max_registers_gap
        ):
            last_idx += 1

        chunks.append([span.name for span in spans[first_idx : last_idx + 1]])
        first_idx = last_idx + 1

    for unknown_name in unknown:
        chunks.append([unknown_name])

    return chunks
