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
import math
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


def _choose_window_seconds(
    optimizer_count: int,
    target_frames: int = 5,
    frame_bytes: int = 246,
) -> int:
    """Choose a query timespan likely to span at least ``target_frames`` frames."""
    if optimizer_count <= 0:
        return 86400
    unit_bytes = 12 + optimizer_count * 26
    target_bytes = 12 + target_frames * frame_bytes
    needed_units = max(2, math.ceil((target_bytes - 12) / unit_bytes))
    return min(86400, max(600, needed_units * 300))


async def _inject_meter_read(
    client,
    *,
    label: str,
    meter_read_idx: int,
    context: str,
) -> None:
    """Execute one FC 0x03 power meter read and log timing."""
    mt0 = time.monotonic()
    meter_vals = await client.get_multiple_as_dict(METER_TEST_REGISTERS)
    active_power = meter_vals[rn.POWER_METER_ACTIVE_POWER].value
    print(
        f"[{label}]   >> METER READ #{meter_read_idx} ({context}) OK "
        f"(active_power={active_power}W) in {time.monotonic() - mt0:.3f}s"
    )


async def _run_interleaved_file_read(
    device: SUN2000Device,
    *,
    window_seconds: int,
    every_n_frames: int,
    interleave_frames: bool,
    interleave_boundaries: bool,
    label: str,
) -> tuple[str, str]:
    """Download optimizer realtime data while injecting FC 0x03 meter reads."""
    client = device.client

    try:
        st0 = time.monotonic()
        end_time = (await device.get(rn.SYSTEM_TIME_RAW)).value
        st_elapsed = time.monotonic() - st0
        if end_time is None:
            return "FAIL", f"[{label}] FAIL: Could not read SYSTEM_TIME_RAW from inverter"
        print(f"[{label}] SYSTEM_TIME_RAW OK ({end_time}) in {st_elapsed:.3f}s (window={window_seconds}s)")

        start_time = end_time - window_seconds
        customised_data = OptimizerRealTimeDataFile.query_within_timespan(
            start_time, end_time
        )
        file_type = OptimizerRealTimeDataFile.FILE_TYPE

        t0 = time.monotonic()
        start_t0 = time.monotonic()
        start_resp = await client.execute(
            StartFileUploadPDU(file_type=file_type, customised_data=customised_data)
        )
        start_elapsed = time.monotonic() - start_t0
        file_length = start_resp.file_length
        data_frame_length = start_resp.data_frame_length
        total_frames = (
            (file_length + data_frame_length - 1) // data_frame_length
            if file_length > 0 and data_frame_length > 0
            else 0
        )
        print(
            f"[{label}] StartFileUpload OK in {start_elapsed:.3f}s: "
            f"file_length={file_length}, frame_length={data_frame_length}, "
            f"expected_frames={total_frames}"
        )

        file_data = b""
        meter_reads = 0

        if interleave_boundaries:
            meter_reads += 1
            await _inject_meter_read(
                client,
                label=label,
                meter_read_idx=meter_reads,
                context="after StartFileUpload",
            )

        effective_every = min(max(1, every_n_frames), max(1, total_frames - 1))
        for frame_no in range(total_frames):
            ft0 = time.monotonic()
            frame_resp = await client.execute(
                UploadFileFramePDU(file_type=file_type, frame_no=frame_no)
            )
            file_data += frame_resp.frame_data
            print(
                f"[{label}]   frame {frame_no + 1}/{total_frames}: "
                f"{len(frame_resp.frame_data)}B in {time.monotonic() - ft0:.3f}s"
            )

            if (
                interleave_frames
                and total_frames >= 2
                and (frame_no + 1) < total_frames
                and ((frame_no + 1) % effective_every == 0)
            ):
                meter_reads += 1
                await _inject_meter_read(
                    client,
                    label=label,
                    meter_read_idx=meter_reads,
                    context=f"after frame {frame_no + 1}/{total_frames}",
                )

        if interleave_boundaries and total_frames > 0:
            meter_reads += 1
            await _inject_meter_read(
                client,
                label=label,
                meter_read_idx=meter_reads,
                context="before CompleteUpload",
            )

        ct0 = time.monotonic()
        file_crc = await client.execute(CompleteUploadPDU(file_type=file_type))
        ct_elapsed = time.monotonic() - ct0
        print(f"[{label}] CompleteUpload OK in {ct_elapsed:.3f}s (crc={file_crc:04x})")
        elapsed = time.monotonic() - t0
    except Exception as err:
        return "FAIL", f"[{label}] FAIL: {type(err).__name__}: {err}"

    swapped_crc = ((file_crc << 8) & 0xFF00) | ((file_crc >> 8) & 0x00FF)
    calculated_crc = int.from_bytes(calculate_crc16(file_data))

    if calculated_crc != swapped_crc:
        return (
            "FAIL",
            f"[{label}] FAIL: CRC mismatch after {meter_reads} interleaved meter reads: "
            f"computed={calculated_crc:04x}, expected={swapped_crc:04x}",
        )

    parsed = OptimizerRealTimeDataFile(file_data)
    opt_count = len(parsed.data_units[0].optimizers) if parsed.data_units else 0
    unit_count = len(parsed.data_units)

    if meter_reads == 0:
        return (
            "INCONCLUSIVE",
            f"[{label}] INCONCLUSIVE: {total_frames} frames + 0 interleaved meter reads "
            f"in {elapsed:.2f}s (CRC OK, {opt_count} optimizers across {unit_count} units; "
            "increase --window to span >=2 frames)",
        )

    return (
        "PASS",
        f"[{label}] PASS: {total_frames} frames + {meter_reads} interleaved meter reads "
        f"completed in {elapsed:.2f}s (CRC OK, {opt_count} optimizers across {unit_count} units)",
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

        # 2. Multi-frame mid-transfer FC 0x03 interleave inside FC 0x41 file upload
        mid_window = (
            args.window
            if args.window is not None
            else _choose_window_seconds(len(baseline))
        )
        mid_status, mid_summary = await _run_interleaved_file_read(
            device,
            window_seconds=mid_window,
            every_n_frames=args.every,
            interleave_frames=True,
            interleave_boundaries=False,
            label="mid-frame",
        )
        print(mid_summary)

        # 3. Boundary FC 0x03 interleave (after StartFileUpload and before CompleteUpload)
        boundary_status, boundary_summary = await _run_interleaved_file_read(
            device,
            window_seconds=600,
            every_n_frames=args.every,
            interleave_frames=False,
            interleave_boundaries=True,
            label="boundary",
        )
        print(boundary_summary)

        print(f"SUMMARY: mid-frame={mid_status}, boundary={boundary_status}")
        if "FAIL" in (mid_status, boundary_status):
            return 1
        if "INCONCLUSIVE" in (mid_status, boundary_status):
            return 2
        return 0
    finally:
        if device is not None:
            await device.stop()
        if client.connected:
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
    parser.add_argument(
        "--window",
        type=int,
        default=None,
        help=(
            "Query timespan in seconds for the mid-frame test "
            "(default: auto-sized to target >=5 frames)"
        ),
    )
    parser.add_argument("--debug", action="store_true", help="Enable debug logging")
    return parser.parse_args(argv)


if __name__ == "__main__":
    raise SystemExit(asyncio.run(_main(parse_args(sys.argv[1:]))))
