"""Hardware, disk, and network profiler + benchmark suite for FlashPipe."""

import asyncio
import os
import platform
import tempfile
import time
from dataclasses import asdict, dataclass

import aiohttp
from rich.console import Console
from rich.panel import Panel
from rich.table import Table

console = Console()


@dataclass
class SystemProfile:
    os_name: str
    cpu_cores_logical: int
    disk_write_mb_s: float
    net_single_mbps: float
    net_multi_mbps: float
    recommended_workers: int
    recommended_max_workers: int
    recommended_chunk_mb: int


def benchmark_disk_write(target_dir: str | None = None, size_mb: int = 32) -> float:
    """Measure sequential disk write throughput (MB/s) using a temporary file."""
    directory = target_dir or tempfile.gettempdir()
    os.makedirs(directory, exist_ok=True)
    tmp_path = os.path.join(directory, f".flashpipe_disk_bench_{os.getpid()}.tmp")
    block = b"\x00" * (1024 * 1024)  # 1 MB
    try:
        t0 = time.perf_counter()
        with open(tmp_path, "wb") as f:
            for _ in range(size_mb):
                f.write(block)
            f.flush()
            os.fsync(f.fileno())
        elapsed = max(time.perf_counter() - t0, 0.001)
        return round(size_mb / elapsed, 2)
    finally:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)


async def benchmark_network(bytes_each: int = 10_000_000) -> tuple[float, float]:
    """Measure single-stream vs 4-stream download Mbps against Cloudflare speed endpoint."""
    url = f"https://speed.cloudflare.com/__down?bytes={bytes_each}"
    timeout = aiohttp.ClientTimeout(total=30)
    connector = aiohttp.TCPConnector(limit=16)

    async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
        # 1. Single stream
        t0 = time.perf_counter()
        total = 0
        async with session.get(url) as resp:
            resp.raise_for_status()
            async for chunk in resp.content.iter_chunked(512 * 1024):
                total += len(chunk)
        single_s = max(time.perf_counter() - t0, 0.001)
        single_mbps = round((total * 8) / (single_s * 1_000_000), 2)

        # 2. 4x concurrent streams (2.5 MB each = 10 MB total)
        part_bytes = max(bytes_each // 4, 1_000_000)
        part_url = f"https://speed.cloudflare.com/__down?bytes={part_bytes}"

        async def fetch_one() -> int:
            got = 0
            async with session.get(part_url) as r:
                r.raise_for_status()
                async for c in r.content.iter_chunked(512 * 1024):
                    got += len(c)
            return got

        t1 = time.perf_counter()
        results = await asyncio.gather(*(fetch_one() for _ in range(4)))
        multi_s = max(time.perf_counter() - t1, 0.001)
        multi_mbps = round((sum(results) * 8) / (multi_s * 1_000_000), 2)

    return single_mbps, multi_mbps


async def run_doctor(target_dir: str | None = None) -> SystemProfile:
    """Run full hardware + disk + network diagnostics and recommend tuning."""
    console.print("[cyan]Running FlashPipe System Doctor...[/]")
    cores = os.cpu_count() or 4
    disk_mb_s = benchmark_disk_write(target_dir=target_dir, size_mb=32)

    try:
        single_mbps, multi_mbps = await benchmark_network(10_000_000)
    except Exception as exc:
        console.print(f"[yellow]Network benchmark skipped ({exc})[/]")
        single_mbps, multi_mbps = 0.0, 0.0

    peak_mbps = max(single_mbps, multi_mbps)
    if peak_mbps <= 35:
        rec_w, rec_max, rec_chunk = 8, 16, 8
    elif peak_mbps <= 150:
        rec_w, rec_max, rec_chunk = 12, 24, 16
    else:
        rec_w, rec_max, rec_chunk = 16, 32, 16

    profile = SystemProfile(
        os_name=f"{platform.system()} {platform.release()} ({platform.machine()})",
        cpu_cores_logical=cores,
        disk_write_mb_s=disk_mb_s,
        net_single_mbps=single_mbps,
        net_multi_mbps=multi_mbps,
        recommended_workers=rec_w,
        recommended_max_workers=rec_max,
        recommended_chunk_mb=rec_chunk,
    )

    table = Table(show_header=False, box=None, expand=True)
    table.add_column("Metric", style="bold cyan")
    table.add_column("Value", style="bold white")
    table.add_row("OS / Arch", profile.os_name)
    table.add_row("Logical CPU Cores", str(profile.cpu_cores_logical))
    table.add_row("Disk Sequential Write", f"{profile.disk_write_mb_s} MB/s")
    table.add_row("Single-Stream Net Speed", f"{profile.net_single_mbps} Mbps")
    table.add_row("4x Concurrent Net Speed", f"{profile.net_multi_mbps} Mbps")
    table.add_row(
        "Optimal FlashPipe Profile",
        f"-w {profile.recommended_workers} -m {profile.recommended_max_workers} (chunk {profile.recommended_chunk_mb} MB)",
    )

    console.print(
        Panel(
            table,
            title="[bold green]FlashPipe System Doctor & Calibration[/]",
            border_style="green",
        )
    )
    return profile


def profile_to_dict(profile: SystemProfile) -> dict:
    return asdict(profile)
