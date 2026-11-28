"""Core FlashPipe v3 async download engine with decoupled disk writer & tail hedging."""

import asyncio
import hashlib
import json
import os
import re
import statistics
import time
import urllib.parse
from dataclasses import dataclass, field

import aiohttp
from rich.console import Console
from rich.live import Live
from rich.panel import Panel
from rich.progress import (
    BarColumn,
    DownloadColumn,
    Progress,
    SpinnerColumn,
    TextColumn,
    TimeRemainingColumn,
    TransferSpeedColumn,
)
from rich.table import Table

from flashpipe.tuner import CongestionAwareTuner

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
STREAM_READ_SIZE = 1024 * 1024  # 1 MB network read buffer
DISK_QUEUE_MAX_ITEMS = 64  # Bounded RAM backpressure (~64 MB in flight)

console = Console()


def format_bytes(num_bytes: float) -> str:
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if num_bytes < 1024.0:
            return f"{num_bytes:.2f} {unit}"
        num_bytes /= 1024.0
    return f"{num_bytes:.2f} PB"


def choose_chunk_size(total_size: int) -> int:
    if total_size >= 2 * 1024**3:
        return 16 * 1024 * 1024
    if total_size >= 256 * 1024**2:
        return 8 * 1024 * 1024
    if total_size >= 32 * 1024**2:
        return 2 * 1024 * 1024
    return 1 * 1024 * 1024


@dataclass
class ActiveChunk:
    chunk_id: int
    start: int
    end: int
    pos: int
    started_at: float
    hedged: bool = False
    completed: bool = False
    task: asyncio.Task | None = None


@dataclass
class PipelineStats:
    total_size: int
    total_chunks: int
    completed_chunks: set[int] = field(default_factory=set)
    bytes_downloaded: int = 0
    session_bytes: int = 0
    active_workers: int = 0
    target_workers: int = 8
    retries: int = 0
    errors_recent: int = 0
    hedged_wins: int = 0
    status_note: str = "Initializing..."
    start_time: float = field(default_factory=time.monotonic)
    last_sample_time: float = field(default_factory=time.monotonic)
    last_sample_bytes: int = 0
    instant_speed: float = 0.0
    best_speed: float = 0.0
    chunk_speeds: list[float] = field(default_factory=list)


async def probe_url(
    session: aiohttp.ClientSession, url: str
) -> tuple[str, int, bool, str]:
    headers = {"User-Agent": USER_AGENT}
    final_url = url
    resp_headers = None

    try:
        async with session.head(url, headers=headers, allow_redirects=True) as resp:
            if resp.status < 400:
                final_url = str(resp.url)
                resp_headers = resp.headers
    except aiohttp.ClientError:
        resp_headers = None

    if resp_headers is None or "Content-Length" not in resp_headers:
        probe_headers = {**headers, "Range": "bytes=0-0"}
        async with session.get(
            url, headers=probe_headers, allow_redirects=True
        ) as resp:
            resp.raise_for_status()
            final_url = str(resp.url)
            resp_headers = resp.headers

    length = 0
    if "Content-Range" in resp_headers:
        m = re.search(r"/(\d+)", resp_headers["Content-Range"])
        if m:
            length = int(m.group(1))
    elif "Content-Length" in resp_headers:
        length = int(resp_headers["Content-Length"])

    accept_ranges = resp_headers.get("Accept-Ranges", "").lower()
    supports_ranges = (
        accept_ranges == "bytes" or "Content-Range" in resp_headers
    ) and length > 0

    filename = ""
    cd = resp_headers.get("Content-Disposition", "")
    if cd:
        m = re.search(r'filename\*?=(?:UTF-8\'\')?"?([^";]+)"?', cd, re.IGNORECASE)
        if m:
            filename = urllib.parse.unquote(m.group(1).strip())
    if not filename:
        path = urllib.parse.urlparse(final_url).path
        filename = os.path.basename(urllib.parse.unquote(path)) or "download.bin"

    return final_url, length, supports_ranges, filename


def build_dashboard(
    stats: PipelineStats, progress: Progress, filename: str, mode: str
) -> Panel:
    elapsed = max(time.monotonic() - stats.start_time, 0.01)
    avg_speed = stats.session_bytes / elapsed
    stats.best_speed = max(stats.best_speed, avg_speed)
    inst_mbps = (stats.instant_speed * 8) / 1_000_000
    avg_mbps = (avg_speed * 8) / 1_000_000

    grid = Table.grid(expand=True)
    grid.add_column(ratio=1)
    grid.add_column(ratio=1)
    grid.add_column(ratio=1)
    grid.add_row(
        f"[bold cyan]Mode:[/] {mode}",
        f"[bold green]Live:[/] {format_bytes(stats.instant_speed)}/s ({inst_mbps:.1f} Mbps)",
        f"[bold yellow]Avg:[/] {format_bytes(avg_speed)}/s ({avg_mbps:.1f} Mbps)",
    )
    grid.add_row(
        f"[bold magenta]Workers:[/] {stats.active_workers}/{stats.target_workers}",
        f"[bold white]Chunks:[/] {len(stats.completed_chunks)}/{stats.total_chunks}",
        f"[bold red]Retries:[/] {stats.retries}  [bold blue]Hedged:[/] {stats.hedged_wins}",
    )
    grid.add_row(
        f"[dim]{stats.status_note}[/]",
        f"[dim]Peak: {format_bytes(stats.best_speed)}/s[/]",
        f"[dim]Elapsed: {int(elapsed)}s[/]",
    )

    layout = Table.grid(expand=True)
    layout.add_row(progress)
    layout.add_row(grid)
    return Panel(
        layout,
        title=f"[bold white]⚡ FlashPipe v3 — {filename}[/]",
        border_style="bright_cyan",
    )


def verify_sha256(file_path: str, expected_hex: str) -> bool:
    h = hashlib.sha256()
    with open(file_path, "rb") as f:
        while chunk := f.read(4 * 1024 * 1024):
            h.update(chunk)
    actual = h.hexdigest().lower()
    return actual == expected_hex.strip().lower()


async def download_single_stream(
    session: aiohttp.ClientSession, url: str, output_path: str, total_size: int
) -> dict:
    stats = PipelineStats(
        total_size=total_size,
        total_chunks=1,
        active_workers=1,
        target_workers=1,
        status_note="Single-stream (server lacks Range support)",
    )
    progress = Progress(
        SpinnerColumn(),
        TextColumn("[bold blue]{task.description}"),
        BarColumn(bar_width=None),
        "[progress.percentage]{task.percentage:>5.1f}%",
        DownloadColumn(),
        TransferSpeedColumn(),
        TimeRemainingColumn(),
        expand=True,
    )
    task_id = progress.add_task("Streaming", total=total_size or None)

    async with session.get(url, headers={"User-Agent": USER_AGENT}) as resp:
        resp.raise_for_status()
        with Live(
            build_dashboard(stats, progress, os.path.basename(output_path), "Single 1x"),
            console=console,
            refresh_per_second=10,
        ) as live:
            with open(output_path, "wb") as f:
                async for chunk in resp.content.iter_chunked(STREAM_READ_SIZE):
                    f.write(chunk)
                    n = len(chunk)
                    stats.bytes_downloaded += n
                    stats.session_bytes += n
                    now = time.monotonic()
                    dt = now - stats.last_sample_time
                    if dt >= 0.4:
                        stats.instant_speed = (
                            stats.session_bytes - stats.last_sample_bytes
                        ) / dt
                        stats.best_speed = max(stats.best_speed, stats.instant_speed)
                        stats.last_sample_time = now
                        stats.last_sample_bytes = stats.session_bytes
                    progress.update(task_id, advance=n)
                    live.update(
                        build_dashboard(
                            stats, progress, os.path.basename(output_path), "Single 1x"
                        )
                    )
    stats.completed_chunks.add(0)
    elapsed = max(time.monotonic() - stats.start_time, 0.01)
    return {
        "mode": "single",
        "elapsed_s": round(elapsed, 2),
        "avg_mb_s": round((stats.session_bytes / elapsed) / (1024 * 1024), 2),
        "peak_mb_s": round(stats.best_speed / (1024 * 1024), 2),
        "hedged_wins": 0,
        "retries": 0,
    }


async def download_adaptive_v3(
    session: aiohttp.ClientSession,
    url: str,
    output_path: str,
    total_size: int,
    initial_workers: int,
    max_workers: int,
    fixed_workers: bool,
) -> dict:
    chunk_size = choose_chunk_size(total_size)
    chunks: list[tuple[int, int, int]] = []
    offset = 0
    idx = 0
    while offset < total_size:
        end = min(offset + chunk_size - 1, total_size - 1)
        chunks.append((idx, offset, end))
        offset = end + 1
        idx += 1

    meta_path = output_path + ".flashmeta.json"
    completed: set[int] = set()
    if os.path.exists(meta_path) and os.path.exists(output_path):
        try:
            with open(meta_path, "r", encoding="utf-8") as mf:
                meta = json.load(mf)
            if (
                meta.get("total_size") == total_size
                and meta.get("chunk_size") == chunk_size
            ):
                completed = set(meta.get("completed", []))
        except Exception:
            completed = set()

    if not completed:
        with open(output_path, "wb") as f:
            f.truncate(total_size)

    already_bytes = sum(
        (chunks[i][2] - chunks[i][1] + 1) for i in completed if i < len(chunks)
    )
    work_queue: asyncio.PriorityQueue[tuple[int, int, int, int]] = (
        asyncio.PriorityQueue()
    )
    for c_idx, c_start, c_end in chunks:
        if c_idx not in completed:
            await work_queue.put((0, c_idx, c_start, c_end))

    disk_queue: asyncio.Queue[tuple[int, bytes] | None] = asyncio.Queue(
        maxsize=DISK_QUEUE_MAX_ITEMS
    )

    stats = PipelineStats(
        total_size=total_size,
        total_chunks=len(chunks),
        completed_chunks=completed,
        bytes_downloaded=already_bytes,
        target_workers=initial_workers,
        status_note="Starting decoupled I/O + gradient tuner...",
    )
    tuner = CongestionAwareTuner(
        initial_workers=initial_workers, min_workers=4, max_workers=max_workers
    )

    progress = Progress(
        SpinnerColumn(),
        TextColumn("[bold cyan]{task.description}"),
        BarColumn(bar_width=None),
        "[progress.percentage]{task.percentage:>5.1f}%",
        DownloadColumn(),
        TransferSpeedColumn(),
        TimeRemainingColumn(),
        expand=True,
    )
    task_id = progress.add_task("Streaming", total=total_size, completed=already_bytes)

    in_flight: dict[int, ActiveChunk] = {}
    meta_dirty = False
    stop_event = asyncio.Event()

    # Bridge async queue -> blocking disk thread cleanly via loop.run_in_executor
    loop = asyncio.get_running_loop()
    disk_file = open(output_path, "r+b")

    async def disk_writer_loop() -> None:
        while True:
            item = await disk_queue.get()
            if item is None:
                disk_queue.task_done()
                break
            pos, data = item
            await loop.run_in_executor(None, _write_at, disk_file, pos, data)
            disk_queue.task_done()

    def _write_at(fh, pos: int, data: bytes) -> None:
        fh.seek(pos)
        fh.write(data)

    async def save_meta_loop() -> None:
        nonlocal meta_dirty
        while not stop_event.is_set():
            await asyncio.sleep(2.0)
            if meta_dirty:
                with open(meta_path, "w", encoding="utf-8") as mf:
                    json.dump(
                        {
                            "total_size": total_size,
                            "chunk_size": chunk_size,
                            "completed": sorted(stats.completed_chunks),
                        },
                        mf,
                    )
                meta_dirty = False

    async def download_range(
        attempt: int, c_idx: int, c_start: int, c_end: int, is_hedge: bool = False
    ) -> None:
        nonlocal meta_dirty
        pos = c_start
        chunk_t0 = time.monotonic()
        active = in_flight.get(c_idx)
        if active is None:
            active = ActiveChunk(
                chunk_id=c_idx,
                start=c_start,
                end=c_end,
                pos=c_start,
                started_at=chunk_t0,
                hedged=is_hedge,
            )
            in_flight[c_idx] = active

        try:
            req_headers = {
                "User-Agent": USER_AGENT,
                "Range": f"bytes={c_start}-{c_end}",
            }
            async with session.get(url, headers=req_headers) as resp:
                if resp.status in (429, 503):
                    stats.errors_recent += 1
                    raise aiohttp.ClientResponseError(
                        resp.request_info,
                        resp.history,
                        status=resp.status,
                        message="Rate limited",
                    )
                resp.raise_for_status()
                async for data in resp.content.iter_chunked(STREAM_READ_SIZE):
                    if stop_event.is_set() or c_idx in stats.completed_chunks:
                        return
                    remaining = c_end - pos + 1
                    if len(data) > remaining:
                        data = data[:remaining]
                    await disk_queue.put((pos, data))
                    n = len(data)
                    prev_max = active.pos
                    pos += n
                    if pos > prev_max:
                        unique_n = pos - prev_max
                        active.pos = pos
                        stats.bytes_downloaded += unique_n
                        stats.session_bytes += unique_n
                        progress.update(task_id, advance=unique_n)

            if pos > c_end:
                if c_idx not in stats.completed_chunks:
                    stats.completed_chunks.add(c_idx)
                    meta_dirty = True
                    dt = max(time.monotonic() - chunk_t0, 0.01)
                    stats.chunk_speeds.append((c_end - c_start + 1) / dt)
                    if is_hedge:
                        stats.hedged_wins += 1
                in_flight.pop(c_idx, None)
            else:
                raise IOError("Incomplete chunk received")
        except asyncio.CancelledError:
            return
        except Exception:
            if c_idx in stats.completed_chunks or is_hedge:
                return
            stats.retries += 1
            stats.errors_recent += 1
            next_attempt = attempt + 1
            if next_attempt <= 8:
                await asyncio.sleep(min(0.5 * next_attempt, 4.0))
                await work_queue.put((next_attempt, c_idx, pos, c_end))
            else:
                stats.status_note = f"Chunk {c_idx} failed after retries"
                stop_event.set()
                raise

    async def worker_loop(worker_id: int) -> None:
        stats.active_workers += 1
        try:
            while not stop_event.is_set():
                if len(stats.completed_chunks) >= stats.total_chunks:
                    return
                if worker_id >= stats.target_workers:
                    await asyncio.sleep(0.2)
                    continue
                try:
                    attempt, c_idx, c_start, c_end = work_queue.get_nowait()
                except asyncio.QueueEmpty:
                    # Speculative Tail-Chunk Hedging: race slow stragglers!
                    candidate = None
                    if in_flight and stats.chunk_speeds:
                        median_spd = statistics.median(stats.chunk_speeds[-32:])
                        now = time.monotonic()
                        for ac in list(in_flight.values()):
                            if ac.hedged or ac.chunk_id in stats.completed_chunks:
                                continue
                            elapsed_c = max(now - ac.started_at, 0.5)
                            rate_c = (ac.pos - ac.start) / elapsed_c
                            rem_bytes = ac.end - ac.pos + 1
                            if rem_bytes >= 512 * 1024 and rate_c < median_spd * 0.35:
                                candidate = ac
                                break
                    if candidate is not None:
                        candidate.hedged = True
                        stats.status_note = f"Hedging slow tail chunk #{candidate.chunk_id}"
                        await download_range(
                            0,
                            candidate.chunk_id,
                            candidate.pos,
                            candidate.end,
                            is_hedge=True,
                        )
                        continue
                    await asyncio.sleep(0.15)
                    continue

                try:
                    await download_range(attempt, c_idx, c_start, c_end, is_hedge=False)
                finally:
                    work_queue.task_done()
        finally:
            stats.active_workers -= 1

    async def telemetry_and_tuner_loop(live: Live) -> None:
        last_tune = time.monotonic()
        last_tune_bytes = 0
        while not stop_event.is_set() and len(stats.completed_chunks) < stats.total_chunks:
            await asyncio.sleep(0.1)
            now = time.monotonic()
            dt = now - stats.last_sample_time
            if dt >= 0.4:
                stats.instant_speed = (
                    stats.session_bytes - stats.last_sample_bytes
                ) / dt
                stats.best_speed = max(stats.best_speed, stats.instant_speed)
                stats.last_sample_time = now
                stats.last_sample_bytes = stats.session_bytes

            if not fixed_workers and (now - last_tune) >= 2.5:
                window_dt = now - last_tune
                window_bps = (stats.session_bytes - last_tune_bytes) / window_dt
                last_tune = now
                last_tune_bytes = stats.session_bytes
                new_w, reason = tuner.update(window_bps, stats.errors_recent)
                stats.target_workers = new_w
                stats.status_note = reason
                stats.errors_recent = 0

            mode_label = "Fixed" if fixed_workers else "FlashPipe AI"
            live.update(
                build_dashboard(stats, progress, os.path.basename(output_path), mode_label)
            )

    try:
        with Live(
            build_dashboard(
                stats,
                progress,
                os.path.basename(output_path),
                "Fixed" if fixed_workers else "FlashPipe AI",
            ),
            console=console,
            refresh_per_second=10,
        ) as live:
            writer_task = asyncio.create_task(disk_writer_loop())
            meta_task = asyncio.create_task(save_meta_loop())
            tuner_task = asyncio.create_task(telemetry_and_tuner_loop(live))
            worker_tasks = [
                asyncio.create_task(worker_loop(i)) for i in range(max_workers)
            ]

            while len(stats.completed_chunks) < stats.total_chunks and not stop_event.is_set():
                await asyncio.sleep(0.2)

            stop_event.set()
            await asyncio.gather(*worker_tasks, return_exceptions=True)
            await disk_queue.put(None)
            await writer_task
            tuner_task.cancel()
            meta_task.cancel()
            live.update(
                build_dashboard(
                    stats, progress, os.path.basename(output_path), "Complete"
                )
            )
    finally:
        disk_file.flush()
        disk_file.close()

    if len(stats.completed_chunks) == stats.total_chunks and os.path.exists(meta_path):
        os.remove(meta_path)

    elapsed = max(time.monotonic() - stats.start_time, 0.01)
    avg_speed = stats.session_bytes / elapsed
    stats.best_speed = max(stats.best_speed, avg_speed)
    console.print(
        f"\n[bold green]Done![/] Saved to [underline]{output_path}[/] "
        f"in [bold]{elapsed:.2f}s[/] | Avg: [bold]{format_bytes(avg_speed)}/s[/] "
        f"| Peak: [bold]{format_bytes(stats.best_speed)}/s[/] | Hedged wins: [bold]{stats.hedged_wins}[/]"
    )
    return {
        "mode": "adaptive_v3",
        "elapsed_s": round(elapsed, 2),
        "avg_mb_s": round(avg_speed / (1024 * 1024), 2),
        "peak_mb_s": round(stats.best_speed / (1024 * 1024), 2),
        "optimal_workers": tuner.state.best_workers,
        "hedged_wins": stats.hedged_wins,
        "retries": stats.retries,
        "tuner_history": tuner.state.history,
    }
