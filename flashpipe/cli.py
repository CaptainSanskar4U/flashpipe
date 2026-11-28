"""CLI entrypoint for FlashPipe v3."""

import argparse
import asyncio
import json
import os
import sys

import aiohttp
from rich.console import Console

from flashpipe import __version__
from flashpipe.engine import (
    download_adaptive_v3,
    download_single_stream,
    format_bytes,
    probe_url,
    verify_sha256,
)
from flashpipe.profiler import profile_to_dict, run_doctor

console = Console()


async def run_async(args: argparse.Namespace) -> int:
    if args.doctor or args.bench:
        profile = await run_doctor(target_dir=args.output)
        if args.report:
            with open(args.report, "w", encoding="utf-8") as rf:
                json.dump(profile_to_dict(profile), rf, indent=2)
            console.print(f"[green]Saved doctor report to {args.report}[/]")
        if not args.url:
            return 0

    url = args.url
    if not url:
        url = input("Paste download URL: ").strip().strip('"')
        if not url:
            console.print("[red]No URL provided.[/]")
            return 1

    timeout = aiohttp.ClientTimeout(total=None, sock_connect=20, sock_read=30)
    connector = aiohttp.TCPConnector(
        limit=max(args.max_workers + 8, 64),
        ttl_dns_cache=300,
        enable_cleanup_closed=True,
    )

    async with aiohttp.ClientSession(
        connector=connector,
        timeout=timeout,
        read_bufsize=2 * 1024 * 1024,
    ) as session:
        console.print("[cyan]Probing URL and server capabilities...[/]")
        final_url, total_size, supports_ranges, auto_name = await probe_url(
            session, url
        )

        downloads_dir = os.path.join(os.path.expanduser("~"), "Downloads")
        if args.output:
            if os.path.isdir(args.output):
                output_path = os.path.join(args.output, auto_name)
            else:
                output_path = args.output
        else:
            output_path = os.path.join(downloads_dir, auto_name)

        os.makedirs(os.path.dirname(os.path.abspath(output_path)), exist_ok=True)
        console.print(
            f"[bold]Target:[/] {output_path} | "
            f"[bold]Size:[/] {format_bytes(total_size) if total_size else 'Unknown'} | "
            f"[bold]Parallel Range:[/] {'YES' if supports_ranges else 'NO'}"
        )

        if supports_ranges:
            metrics = await download_adaptive_v3(
                session,
                final_url,
                output_path,
                total_size,
                args.workers,
                args.max_workers,
                args.fixed,
            )
        else:
            metrics = await download_single_stream(
                session, final_url, output_path, total_size
            )

        if args.sha256:
            ok = verify_sha256(output_path, args.sha256)
            if ok:
                console.print("[bold green]SHA-256 verified OK.[/]")
            else:
                console.print("[bold red]SHA-256 mismatch![/]")
                return 2

        if args.report:
            with open(args.report, "w", encoding="utf-8") as rf:
                json.dump(metrics, rf, indent=2)
            console.print(f"[green]Telemetry report saved to {args.report}[/]")

    return 0


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="flashpipe",
        description="FlashPipe v3 — Congestion-Aware, Tail-Hedged Async Download Engine",
    )
    parser.add_argument("url", nargs="?", help="Direct HTTP/HTTPS download URL")
    parser.add_argument("-o", "--output", help="Output file path or directory")
    parser.add_argument(
        "-w", "--workers", type=int, default=8, help="Initial workers (default: 8)"
    )
    parser.add_argument(
        "-m",
        "--max-workers",
        type=int,
        default=24,
        help="Max adaptive workers (default: 24)",
    )
    parser.add_argument(
        "--fixed", action="store_true", help="Disable adaptive concurrency tuning"
    )
    parser.add_argument(
        "--doctor",
        "--bench",
        dest="doctor",
        action="store_true",
        help="Run hardware, disk, and network benchmark & calibration",
    )
    parser.add_argument("--sha256", help="Verify downloaded file against SHA-256 hex")
    parser.add_argument("--report", help="Save JSON telemetry/benchmark report to path")
    parser.add_argument(
        "-v", "--version", action="version", version=f"FlashPipe {__version__}"
    )

    args = parser.parse_args()
    args.bench = False
    code = asyncio.run(run_async(args))
    sys.exit(code)


if __name__ == "__main__":
    main()
