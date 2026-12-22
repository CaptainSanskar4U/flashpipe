# ⚡ FlashPipe

[![CI](https://github.com/CaptainSanskar4U/flashpipe/actions/workflows/ci.yml/badge.svg)](https://github.com/CaptainSanskar4U/flashpipe/actions/workflows/ci.yml)
[![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue.svg)](https://www.python.org/downloads/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

**A congestion-aware, tail-hedged async download engine in Python.**  
Built to eliminate **TCP bufferbloat** and **99% tail-chunk stalls** on real-world Wi-Fi, NVMe/HDD storage, and high-latency CDNs.

---

## Why FlashPipe?

Most multi-connection downloaders blindly open 16–32 connections and hope for the best. That causes two classic failures:
1. **Connection Flooding / Bufferbloat:** Opening 32 sockets on a 20–100 Mbps Wi-Fi link triggers packet loss, retries, and *lower* average throughput.
2. **The 99% Tail Stall:** One slow TCP stream holds the final chunk at KB/s while every other worker sits idle.

FlashPipe fixes both:
* **Gradient-Bandit Concurrency Tuner (`flashpipe/tuner.py`):** Scores every 2.5s window by `throughput * (1 - 0.15 * retries)` and locks at the exact knee of your bandwidth curve.
* **Speculative Tail-Chunk Hedging (`flashpipe/engine.py`):** When the queue drains and an active chunk drops below `0.35x` median worker speed, an idle fast worker races the remaining byte range. First to finish wins.
* **Decoupled Ring-Buffered Disk I/O:** Network coroutines push 1 MB buffers into a bounded `asyncio.Queue` drained via executor writes—keeping the event loop 100% non-blocking.
* **Hardware-Calibrated System Doctor (`--doctor`):** Benchmarks your sequential disk write speed and single vs. multi-stream network throughput to recommend optimal `-w`, `-m`, and chunk settings.
* **10 FPS Live Telemetry (`rich`) + JSON Reports (`--report`):** Real-time speed (MB/s & Mbps), peak speed, hedged wins, retries, SHA-256 verification, and ETA.

---

## Architecture

```mermaid
flowchart LR
    U[URL Probe] --> Q[Priority Work Queue]
    Q --> W[Async Workers<br/>aiohttp + Keep-Alive]
    T[Gradient Bandit Tuner] -->|Adjusts Workers| W
    W -->|Tail < 0.35x Median| H[Speculative Hedge Race]
    W -->|Bounded 64MB Queue| D[Decoupled Disk Writer]
    D --> F[(Target File + .flashmeta.json)]
```

---

## Quick Start

```bash
git clone https://github.com/CaptainSanskar4U/flashpipe.git
cd flashpipe
pip install -e .
```

### Run System Doctor (Benchmark & Calibrate Your PC)
```bash
flashpipe --doctor
```

### Download a File
```bash
flashpipe "https://example.com/large-file.iso"
```

### Verify SHA-256 & Export Telemetry
```bash
flashpipe "https://example.com/large-file.iso" --sha256 <EXPECTED_HEX> --report metrics.json
```

> **Windows shortcut:** Double-click `flash.bat` and paste any URL.

---

## CLI Options

| Flag | Description | Default |
| :--- | :--- | :--- |
| `url` | Direct HTTP/HTTPS download URL (prompts if omitted) | — |
| `-o, --output` | Output file path or directory | `~/Downloads` |
| `-w, --workers` | Initial parallel workers | `8` |
| `-m, --max-workers` | Max adaptive workers | `24` |
| `--fixed` | Disable adaptive concurrency tuning | `False` |
| `--doctor, --bench` | Run hardware, disk, and network benchmark | `False` |
| `--sha256` | Verify downloaded file against SHA-256 hex | — |
| `--report` | Save JSON telemetry/benchmark report to path | — |

---

## Running Tests

```bash
python -m unittest discover -s tests -v
```

---

## Contributing

1. Fork or branch from `main`.
2. Install in editable mode with dev tools: `pip install -e ".[dev]"`.
3. Run the test suite before opening a PR: `python -m unittest discover -s tests -v`.

---

## License

[MIT](LICENSE)
