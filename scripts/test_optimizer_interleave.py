#!/usr/bin/env python3
"""Stage 2 diagnostic script: test interleaving power meter reads (FC 0x03) inside an
active Huawei optimizer file transfer (FC 0x41).

Usage (pause Home Assistant's Huawei Solar integration first so only one TCP
connection is open to the inverter/SDongle):

    .venv/bin/python scripts/test_optimizer_interleave.py \
        --host 192.168.1.100 --port 502 --unit-id 1 \
        --username installer --password 00000a
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import sys
import time

from huawei_solar import (
    SUN2000Device,
    create_device_instance,
    create_tcp_client,
    register_names as rn,
)
from huawei_solar.files import OptimizerRealTimeDataFile
from huawei_solar.modbus_pdu import (
    CompleteUploadPDU,
    StartFileUploadPDU,
    UploadFileFramePDU,
)
from tmodbus.utils.crc import calculate_crc16

METER_TEST_REGISTERS = [
    rn.POWER_METER_ACTIVE_POWER,
    rn.GRID_EXPORTED_ENERGY,
    rn.GRID_ACCUMULATED_ENERGY,
]


async def _run_interleaved_file_read(
    device: SUN2000Device,
    *,
    every_n_frames: int,
) -> tuple[bool, str]:
    """Download optimizer realtime data while injecting FC 0x03 meter reads between frames."""
    client = device.client

    end_time = (await device.get(rn.SYSTEM_TIME_RAW)).value
    if end_time is None:
        return False, "Could not read SYSTEM_TIME_RAW from inverter"
    start_time = end_time - 600
    customised_data = OptimizerRealTimeDataFile.query_within_timespan(
        start_time, end_time
    )
    file_type = OptimizerRealTimeDataFile.FILE_TYPE

    t0 = time.monotonic()
    start_resp = await client.execute(
        StartFileUploadPDU(file_type=file_type, customised_data=customised_data)
    )
    file_length = start_resp.file_length
    data_frame_length = start_resp.data_frame_length
    total_frames = (file_length + data_frame_length - 1) // data_frame_length
    print(
        f"[interleave] StartFileUpload OK: file_length={file_length}, "
        f"frame_length={data_frame_length}, expected_frames={total_frames}"
    )

    file_data = b""
    meter_reads = 0
    for frame_no in range(total_frames):
        ft0 = time.monotonic()
        frame_resp = await client.execute(
            UploadFileFramePDU(file_type=file_type, frame_no=frame_no)
        )
        file_data += frame_resp.frame_data
        print(
            f"[interleave]   frame {frame_no + 1}/{total_frames}: "
            f"{len(frame_resp.frame_data)}B in {time.monotonic() - ft0:.3f}s"
        )

        # Interleave a standard FC 0x03 power meter read mid-transfer
        if (frame_no + 1) < total_frames and ((frame_no + 1) % every_n_frames == 0):
            mt0 = time.monotonic()
            meter_vals = await client.get_multiple_as_dict(METER_TEST_REGISTERS)
            meter_reads += 1
            active_power = meter_vals[rn.POWER_METER_ACTIVE_POWER].value
            print(
                f"[interleave]   >> METER READ #{meter_reads} OK "
                f"(active_power={active_power}W) in {time.monotonic() - mt0:.3f}s"
            )

    file_crc = await client.execute(CompleteUploadPDU(file_type=file_type))
    swapped_crc = ((file_crc << 8) & 0xFF00) | ((file_crc >> 8) & 0x00FF)
    calculated_crc = int.from_bytes(calculate_crc16(file_data))
    elapsed = time.monotonic() - t0

    if calculated_crc != swapped_crc:
        return (
            False,
            f"CRC mismatch after {meter_reads} interleaved meter reads: "
            f"computed={calculated_crc:04x}, expected={swapped_crc:04x}",
        )

    parsed = OptimizerRealTimeDataFile(file_data)
    opt_count = len(parsed.data_units[0].optimizers) if parsed.data_units else 0
    return (
        True,
        f"PASS: {total_frames} frames + {meter_reads} interleaved meter reads "
        f"completed in {elapsed:.2f}s (CRC OK, {opt_count} optimizers decoded)",
    )


async def _main(args: argparse.Namespace) -> int:
    if args.debug:
        logging.basicConfig(level=logging.DEBUG)
    else:
        logging.basicConfig(level=logging.INFO)

    client = create_tcp_client(host=args.host, port=args.port, unit_id=args.unit_id)
    device = None
    try:
        device = await create_device_instance(client)
        if not isinstance(device, SUN2000Device):
            print(f"Expected SUN2000Device, got {type(device).__name__}")
            return 2

        if args.username and args.password:
            await device.login(args.username, args.password)

        print(f"Connected to {device.model_name} (SN {device.serial_number})")

        # 1. Baseline non-interleaved optimizer read
        t0 = time.monotonic()
        baseline = await device.get_latest_optimizer_history_data()
        print(
            f"[baseline] Non-interleaved optimizer read OK: "
            f"{len(baseline)} optimizers in {time.monotonic() - t0:.2f}s"
        )

        # 2. Interleaved FC 0x03 meter read inside FC 0x41 file upload
        ok, summary = await _run_interleaved_file_read(
            device, every_n_frames=args.every
        )
        print(summary)
        return 0 if ok else 1
    finally:
        if device is not None:
            await device.stop()
        else:
            await client.disconnect()


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", required=True, help="Inverter or SDongle IP address")
    parser.add_argument("--port", type=int, default=502, help="Modbus TCP port")
    parser.add_argument("--unit-id", type=int, default=1, help="Modbus slave/unit ID")
    parser.add_argument("--username", default=None, help="Installer username (if needed)")
    parser.add_argument("--password", default=None, help="Installer password (if needed)")
    parser.add_argument(
        "--every",
        type=int,
        default=2,
        help="Inject one meter read after every N optimizer file frames (default: 2)",
    )
    parser.add_argument("--debug", action="store_true", help="Enable debug logging")
    return parser.parse_args(argv)


if __name__ == "__main__":
    raise SystemExit(asyncio.run(_main(parse_args(sys.argv[1:]))))
