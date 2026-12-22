"""Unit and integration tests for FlashPipe v3."""

import asyncio
import hashlib
import os
import tempfile
import unittest

import aiohttp
from aiohttp import web

from flashpipe.engine import (
    choose_chunk_size,
    download_adaptive_v3,
    probe_url,
    verify_sha256,
)
from flashpipe.tuner import CongestionAwareTuner


class TestTuner(unittest.TestCase):
    def test_backs_off_on_errors(self) -> None:
        tuner = CongestionAwareTuner(initial_workers=16, min_workers=4, max_workers=24)
        new_w, reason = tuner.update(window_bps=2_000_000, errors=3)
        self.assertEqual(new_w, 12)
        self.assertIn("Congestion", reason)

    def test_clamps_at_min_workers_on_repeated_errors(self) -> None:
        tuner = CongestionAwareTuner(initial_workers=6, min_workers=4, max_workers=24)
        new_w, _ = tuner.update(window_bps=500_000, errors=5)
        self.assertEqual(new_w, 4)
        new_w2, _ = tuner.update(window_bps=500_000, errors=5)
        self.assertEqual(new_w2, 4)

    def test_scales_up_on_gain_and_locks_on_plateau(self) -> None:
        tuner = CongestionAwareTuner(initial_workers=8, min_workers=4, max_workers=24)
        w1, _ = tuner.update(window_bps=1_000_000, errors=0)
        self.assertEqual(w1, 12)
        w2, _ = tuner.update(window_bps=1_500_000, errors=0)
        self.assertEqual(w2, 16)
        # Flat plateau (<5% gain) should lock at best_workers (12)
        w3, reason = tuner.update(window_bps=1_510_000, errors=0)
        self.assertTrue(tuner.state.locked)
        self.assertIn("Plateau", reason)
        self.assertEqual(w3, 12)

    def test_chunk_size_tiers(self) -> None:
        self.assertEqual(choose_chunk_size(5 * 1024**3), 16 * 1024 * 1024)
        self.assertEqual(choose_chunk_size(512 * 1024**2), 8 * 1024 * 1024)
        self.assertEqual(choose_chunk_size(64 * 1024**2), 2 * 1024 * 1024)
        self.assertEqual(choose_chunk_size(4 * 1024**2), 1 * 1024 * 1024)


class TestAdaptiveEngineIntegration(unittest.TestCase):
    def test_local_range_server_end_to_end(self) -> None:
        payload = os.urandom(3 * 1024 * 1024 + 12345)  # ~3.01 MB random bytes
        expected_sha = hashlib.sha256(payload).hexdigest()

        async def run_test() -> None:
            async def handle_file(request: web.Request) -> web.Response:
                total = len(payload)
                if request.method == "HEAD":
                    return web.Response(
                        headers={
                            "Content-Length": str(total),
                            "Accept-Ranges": "bytes",
                        }
                    )
                range_hdr = request.headers.get("Range")
                if range_hdr and range_hdr.startswith("bytes="):
                    start_s, end_s = range_hdr[6:].split("-")
                    start = int(start_s)
                    end = int(end_s) if end_s else total - 1
                    end = min(end, total - 1)
                    body = payload[start : end + 1]
                    return web.Response(
                        status=206,
                        body=body,
                        headers={
                            "Content-Range": f"bytes {start}-{end}/{total}",
                            "Content-Length": str(len(body)),
                            "Accept-Ranges": "bytes",
                        },
                    )
                return web.Response(
                    body=payload,
                    headers={"Content-Length": str(total), "Accept-Ranges": "bytes"},
                )

            app = web.Application()
            app.router.add_route("HEAD", "/test.bin", handle_file)
            app.router.add_route("GET", "/test.bin", handle_file)

            runner = web.AppRunner(app)
            await runner.setup()
            site = web.TCPSite(runner, "127.0.0.1", 0)
            await site.start()
            port = site._server.sockets[0].getsockname()[1]
            url = f"http://127.0.0.1:{port}/test.bin"

            with tempfile.TemporaryDirectory() as tmpdir:
                out_path = os.path.join(tmpdir, "out.bin")
                async with aiohttp.ClientSession() as session:
                    final_url, total_size, supports_ranges, _ = await probe_url(
                        session, url
                    )
                    self.assertTrue(supports_ranges)
                    self.assertEqual(total_size, len(payload))
                    metrics = await download_adaptive_v3(
                        session,
                        final_url,
                        out_path,
                        total_size,
                        initial_workers=4,
                        max_workers=8,
                        fixed_workers=False,
                    )
                self.assertEqual(metrics["retries"], 0)
                self.assertTrue(verify_sha256(out_path, expected_sha))

            await runner.cleanup()

        asyncio.run(run_test())


class TestVerifySha256(unittest.TestCase):
    def test_mismatch_returns_false(self) -> None:
        with tempfile.NamedTemporaryFile(delete=False) as tmp:
            tmp.write(b"flashpipe-test-payload")
            tmp_path = tmp.name
        try:
            self.assertFalse(verify_sha256(tmp_path, "0" * 64))
        finally:
            os.remove(tmp_path)

    def test_case_insensitive_hex(self) -> None:
        data = b"flashpipe-test-payload"
        expected_upper = hashlib.sha256(data).hexdigest().upper()
        with tempfile.NamedTemporaryFile(delete=False) as tmp:
            tmp.write(data)
            tmp_path = tmp.name
        try:
            self.assertTrue(verify_sha256(tmp_path, expected_upper))
        finally:
            os.remove(tmp_path)


if __name__ == "__main__":
    unittest.main()
