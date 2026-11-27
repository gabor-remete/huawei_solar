"""Specialized DataUpdateCoordinators for Huawei Solar entities."""

from collections.abc import Awaitable, Callable
from datetime import timedelta
from itertools import chain
import logging
from typing import Any

from huawei_solar import (
    ConnectionInterruptedException,
    DecodeError,
    EMMADevice,
    HuaweiSolarException,
    ReadException,
    RegisterName,
    Result,
    SUN2000Device,
    register_names as rn,
)
from huawei_solar.device.base import HuaweiSolarDevice
from huawei_solar.files import OptimizerRealTimeData, OptimizerRealTimeDataFile
from huawei_solar.modbus_pdu import (
    CompleteUploadPDU,
    PermissionDeniedError,
    StartFileUploadPDU,
    UploadFileFramePDU,
)
from tmodbus.exceptions import ModbusConnectionError, ModbusResponseError, TModbusError
from tmodbus.utils.crc import calculate_crc16

from homeassistant.core import HomeAssistant
from homeassistant.helpers.debounce import Debouncer
from homeassistant.helpers.device_registry import DeviceInfo
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator, UpdateFailed

from .scheduler import (
    ModbusLease,
    ModbusPriority,
    ModbusPriorityScheduler,
    split_register_chunks,
)

_LOGGER = logging.getLogger(__name__)


class HuaweiSolarUpdateCoordinator(
    DataUpdateCoordinator[dict[RegisterName, Result[Any]]]
):
    """A specialised DataUpdateCoordinator for Huawei Solar entities."""

    device: HuaweiSolarDevice
    scheduler: ModbusPriorityScheduler
    priority: ModbusPriority

    def __init__(
        self,
        hass: HomeAssistant,
        logger: logging.Logger,
        device: HuaweiSolarDevice,
        name: str,
        update_interval: timedelta | None = None,
        update_method: Callable[[], Awaitable[dict[RegisterName, Result[Any]]]]
        | None = None,
        request_refresh_debouncer: Debouncer | None = None,
        scheduler: ModbusPriorityScheduler | None = None,
        priority: ModbusPriority = ModbusPriority.NORMAL,
    ) -> None:
        """Create a HuaweiSolarUpdateCoordinator."""
        super().__init__(
            hass,
            logger,
            name=name,
            update_interval=update_interval,
            update_method=update_method,
            request_refresh_debouncer=request_refresh_debouncer,
        )
        self.device = device
        self.scheduler = scheduler or ModbusPriorityScheduler()
        self.priority = priority

    async def _async_update_data(self) -> dict[RegisterName, Result[Any]]:
        register_names_set = set(
            chain.from_iterable(ctx["register_names"] for ctx in self.async_contexts())
        )
        if not register_names_set:
            return {}

        chunks = split_register_chunks(register_names_set)
        results: dict[RegisterName, Result[Any]] = {}
        try:
            async with self.scheduler.hold(self.priority) as lease:
                for idx, chunk in enumerate(chunks):
                    if idx > 0:
                        await lease.yield_if_higher_priority()
                    results.update(await self.device.batch_update(chunk))
            return results
        except TimeoutError as err:
            raise UpdateFailed(
                f"Timeout communicating with {self.device.serial_number}: "
                "the device did not respond in time"
            ) from err
        except ReadException as err:
            if err.modbus_exception_code == 0x02:  # ILLEGAL_DATA_ADDRESS
                _LOGGER.error(
                    "Device %s reported an illegal address error during a batch update. "
                    "This likely means the library is querying a register that is not "
                    "supported by your specific device. "
                    "To find the culprit: systematically disable sensors one by one in "
                    "Home Assistant, wait at least 30 seconds after each change, and "
                    "check whether the error disappears. Please report the offending "
                    "sensor to the integration maintainers.",
                    self.device.serial_number,
                )
            raise UpdateFailed(
                f"Could not update {self.device.serial_number} values: {err}"
            ) from err
        except ConnectionInterruptedException as err:
            _LOGGER.warning(
                "Connection to %s was interrupted during update. "
                "The inverter only supports one Modbus connection at a time - "
                "check whether another device has connected to the inverter",
                self.device.serial_number,
            )
            raise UpdateFailed(
                f"Connection to {self.device.serial_number} was interrupted, probably by another device. "
                "The inverter only supports one Modbus connection at a time."
            ) from err
        except HuaweiSolarException as err:
            raise UpdateFailed(
                f"Could not update {self.device.serial_number} values: {err}"
            ) from err


class HuaweiSolarOptimizerUpdateCoordinator(
    DataUpdateCoordinator[dict[int, OptimizerRealTimeData]]
):
    """A specialised DataUpdateCoordinator for Huawei Solar optimizers."""

    scheduler: ModbusPriorityScheduler
    priority: ModbusPriority

    def __init__(
        self,
        hass: HomeAssistant,
        logger: logging.Logger,
        device: SUN2000Device,
        optimizer_device_infos: dict[int, DeviceInfo],
        name: str,
        update_interval: timedelta | None = None,
        request_refresh_debouncer: Debouncer | None = None,
        scheduler: ModbusPriorityScheduler | None = None,
        priority: ModbusPriority = ModbusPriority.LOW,
        enable_interleaving: bool = True,
    ) -> None:
        """Create a HuaweiSolarRegisterUpdateCoordinator."""
        super().__init__(
            hass,
            logger,
            name=name,
            update_interval=update_interval,
            request_refresh_debouncer=request_refresh_debouncer,
        )
        self.device = device
        self.optimizer_device_infos = optimizer_device_infos
        self.scheduler = scheduler or ModbusPriorityScheduler()
        self.priority = priority
        self._interleave_supported: bool = enable_interleaving

    def _can_interleave_file_read(self) -> bool:
        """Return True if frame-level preemptible FC 0x41 file reads are supported."""
        return (
            self._interleave_supported
            and hasattr(self.device, "client")
            and hasattr(self.device, "update_lock")
            and hasattr(self.device.client, "execute")
        )

    async def _async_get_system_time(self) -> int | None:
        """Retrieve the current device epoch time used for optimizer history queries."""
        primary_device = getattr(self.device, "primary_device", None)
        if primary_device is not None and isinstance(primary_device, EMMADevice):
            async with self.device.update_lock:
                emma_local_time = (
                    await primary_device.client.get(rn.EMMA_LOCAL_TIME)
                ).value
            return (
                int(emma_local_time.timestamp())
                if emma_local_time is not None
                else None
            )

        return (await self.device.get(rn.SYSTEM_TIME_RAW)).value

    async def _async_fallback_to_atomic_optimizer_read(
        self,
        lease: ModbusLease,
        reason: str,
        err: Exception,
    ) -> dict[int, OptimizerRealTimeData]:
        """Disable interleaving after preemption failure and fall back to atomic read."""
        _LOGGER.warning(
            "Interleaved optimizer file read for %s %s (%s); "
            "falling back to atomic optimizer downloads",
            self.device.serial_number,
            reason,
            err,
        )
        self._interleave_supported = False
        await lease.yield_if_higher_priority()
        return await self.device.get_latest_optimizer_history_data()

    async def _async_read_optimizer_history_preemptible(
        self,
        lease: ModbusLease,
    ) -> dict[int, OptimizerRealTimeData]:
        """Download optimizer realtime history while yielding to HIGH requests between PDUs."""
        end_time = await self._async_get_system_time()
        if end_time is None:
            msg = (
                "Could not retrieve system time. "
                "Cannot proceed with reading optimizer data."
            )
            raise ReadException(msg)

        start_time = end_time - 600
        customised_data = OptimizerRealTimeDataFile.query_within_timespan(
            start_time, end_time
        )
        await lease.yield_if_higher_priority()

        if hasattr(self.device, "ensure_logged_in"):
            logged_in = await self.device.ensure_logged_in()
            if not logged_in:
                _LOGGER.warning(
                    "Could not login, reading optimizer data from %s may fail",
                    self.device.serial_number,
                )
            await lease.yield_if_higher_priority()

        file_type = OptimizerRealTimeDataFile.FILE_TYPE
        preempted_during_session = False
        try:
            async with self.device.update_lock:
                start_upload_response = await self.device.client.execute(
                    StartFileUploadPDU(
                        file_type=file_type,
                        customised_data=customised_data,
                    ),
                )
            file_length = start_upload_response.file_length
            data_frame_length = start_upload_response.data_frame_length
            if file_length > 0 and data_frame_length <= 0:
                msg = (
                    f"Invalid optimizer data frame length {data_frame_length} "
                    f"for file length {file_length}"
                )
                raise DecodeError(msg)

            if await lease.yield_if_higher_priority(
                max_waiter_priority=ModbusPriority.HIGH
            ):
                preempted_during_session = True

            file_data = b""
            next_frame_no = 0
            while (
                data_frame_length > 0
                and (next_frame_no * data_frame_length) < file_length
            ):
                async with self.device.update_lock:
                    data_upload_response = await self.device.client.execute(
                        UploadFileFramePDU(
                            file_type=file_type,
                            frame_no=next_frame_no,
                        ),
                    )
                file_data += data_upload_response.frame_data
                next_frame_no += 1

                if await lease.yield_if_higher_priority(
                    max_waiter_priority=ModbusPriority.HIGH
                ):
                    preempted_during_session = True

            async with self.device.update_lock:
                file_crc = await self.device.client.execute(
                    CompleteUploadPDU(file_type=file_type),
                )
        except PermissionDeniedError:
            await lease.yield_if_higher_priority()
            return await self.device.get_latest_optimizer_history_data()
        except ModbusConnectionError as err:
            _LOGGER.exception("Connection error while reading file %#x", file_type)
            msg = f"Connection failed when trying to read file {file_type:#x}"
            raise ConnectionInterruptedException(msg) from err
        except (ModbusResponseError, TModbusError) as err:
            if preempted_during_session:
                return await self._async_fallback_to_atomic_optimizer_read(
                    lease, "failed after preemption", err
                )
            if isinstance(err, ModbusResponseError):
                msg = (
                    f"Failed to read file {file_type:#x}: "
                    f"received {type(err).__name__}"
                )
                raise ReadException(
                    msg, modbus_exception_code=err.error_code
                ) from err
            msg = f"Failed to read file {file_type:#x}: {err}"
            raise ReadException(msg) from err

        try:
            swapped_crc = ((file_crc << 8) & 0xFF00) | ((file_crc >> 8) & 0x00FF)
            if (
                calculated_crc := int.from_bytes(calculate_crc16(file_data))
            ) != swapped_crc:
                msg = (
                    f"Computed CRC {calculated_crc:04x} for file {file_type} "
                    f"does not match expected value {swapped_crc:04x}"
                )
                raise DecodeError(msg)

            real_time_data = OptimizerRealTimeDataFile(file_data)
        except DecodeError as err:
            if preempted_during_session:
                return await self._async_fallback_to_atomic_optimizer_read(
                    lease, "produced invalid data after preemption", err
                )
            raise

        if len(real_time_data.data_units) == 0:
            return {}

        latest_unit = real_time_data.data_units[0]
        return {opt.optimizer_address: opt for opt in latest_unit.optimizers}

    async def _async_update_data(self) -> dict[int, OptimizerRealTimeData]:
        """Retrieve the latest values from the optimizers."""
        try:
            async with self.scheduler.hold(self.priority) as lease:
                if self._can_interleave_file_read():
                    return await self._async_read_optimizer_history_preemptible(lease)
                return await self.device.get_latest_optimizer_history_data()
        except TimeoutError as err:
            raise UpdateFailed(
                f"Timeout communicating with {self.device.serial_number} optimizers: "
                "the device did not respond in time"
            ) from err
        except ConnectionInterruptedException as err:
            _LOGGER.warning(
                "Connection to %s was interrupted during optimizer update. "
                "The inverter only supports one Modbus connection at a time - "
                "check whether another device has connected to the inverter",
                self.device.serial_number,
            )
            raise UpdateFailed(
                f"Connection to {self.device.serial_number} was interrupted, probably by another device. "
                "The inverter only supports one Modbus connection at a time."
            ) from err
        except DecodeError as err:
            raise UpdateFailed(
                f"Could not decode optimizer data from {self.device.serial_number}: {err}. "
                "This is typically a transient problem that will resolve itself when the device generates a "
                "new optimizer data file.",
                retry_after=5 * 60,  # optimizer files are generated every 5 minutes
            ) from err
        except HuaweiSolarException as err:
            raise UpdateFailed(
                f"Could not update {self.device.serial_number} optimizer values: {err}"
            ) from err


async def create_optimizer_update_coordinator(
    hass: HomeAssistant,
    device: SUN2000Device,
    optimizer_device_infos: dict[int, DeviceInfo],
    update_interval: timedelta | None,
    *,
    scheduler: ModbusPriorityScheduler | None = None,
    priority: ModbusPriority = ModbusPriority.LOW,
) -> HuaweiSolarOptimizerUpdateCoordinator:
    """Create and refresh entities of an HuaweiSolarOptimizerUpdateCoordinator."""

    coordinator = HuaweiSolarOptimizerUpdateCoordinator(
        hass,
        _LOGGER,
        device=device,
        optimizer_device_infos=optimizer_device_infos,
        name=f"{device.serial_number}_optimizer_data_update_coordinator",
        update_interval=update_interval,
        scheduler=scheduler,
        priority=priority,
    )

    await coordinator.async_refresh()

    return coordinator
