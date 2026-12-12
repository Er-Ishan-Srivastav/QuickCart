"""Low-rate HTTP load smoke test for QuickCart.

Example (safe default):
    python tests/load/http_load.py --duration 30 --rps 1

Higher rates are blocked unless --allow-high-rate is explicitly supplied.
This script measures HTTP request throughput/latency, NOT Kafka event throughput.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import csv
import os
import statistics
import sys
import time
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

REPO_ROOT = Path(__file__).resolve().parents[2]


def _request(url: str, timeout: float) -> tuple[int | None, float, str | None]:
    started = time.perf_counter()
    try:
        request = Request(url, headers={"Accept": "application/json", "User-Agent": "QuickCart-QA-load-check/1.0"}, method="GET")
        with urlopen(request, timeout=timeout) as response:
            response.read(1024)  # Read a small part only; this is a health/availability probe.
            status = response.status
        return status, (time.perf_counter() - started) * 1000, None
    except HTTPError as exc:
        return exc.code, (time.perf_counter() - started) * 1000, f"HTTP {exc.code}"
    except (URLError, TimeoutError, OSError) as exc:
        return None, (time.perf_counter() - started) * 1000, str(exc)


def _percentile(values: list[float], percentile: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, int(round((percentile / 100) * (len(ordered) - 1)))))
    return round(ordered[index], 2)


def main() -> int:
    parser = argparse.ArgumentParser(description="Run a configurable HTTP load smoke test against QuickCart.")
    parser.add_argument("--base-url", default=os.getenv("QUICKCART_BASE_URL", ""), help="API base URL; defaults to QUICKCART_BASE_URL.")
    parser.add_argument("--path", default="/api/v1/health", help="GET path to exercise (default: /api/v1/health).")
    parser.add_argument("--duration", type=float, default=30, help="Test duration in seconds (default: 30).")
    parser.add_argument("--rps", type=float, default=float(os.getenv("QUICKCART_LOAD_RPS", "1")), help="Target requests per second (safe default: 1).")
    parser.add_argument("--concurrency", type=int, default=10, help="Maximum in-flight requests (default: 10).")
    parser.add_argument("--timeout", type=float, default=5, help="Per-request timeout in seconds (default: 5).")
    parser.add_argument("--allow-high-rate", action="store_true", help="Required for rates above 20 requests/second; use only after the platform owner approves a capacity plan.")
    parser.add_argument("--output", default="tests/reports/http_load_results.csv", help="CSV evidence output path.")
    args = parser.parse_args()

    if not args.base_url.strip():
        parser.error("Set QUICKCART_BASE_URL or pass --base-url. No target will be guessed.")
    if args.duration <= 0 or args.rps <= 0 or args.concurrency <= 0 or args.timeout <= 0:
        parser.error("duration, rps, concurrency and timeout must all be positive.")
    if args.rps > 20 and not args.allow_high_rate:
        parser.error("Rates above 20 RPS require --allow-high-rate and prior capacity approval from the platform owner.")
    if args.rps > 20 and args.concurrency < min(50, int(args.rps)):
        parser.error("For a high-rate run, set --concurrency to at least min(50, requested RPS) after capacity approval.")

    url = args.base_url.rstrip("/") + "/" + args.path.lstrip("/")
    results: list[tuple[int | None, float, str | None]] = []
    pending: set[concurrent.futures.Future] = set()
    interval = 1.0 / args.rps
    started_at = time.monotonic()
    finish_at = started_at + args.duration
    next_submit = started_at

    print(f"Target: {url}")
    print(f"Requested rate: {args.rps:g} RPS for {args.duration:g}s; max in-flight: {args.concurrency}")
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.concurrency) as executor:
        while next_submit < finish_at:
            now = time.monotonic()
            if now < next_submit:
                time.sleep(next_submit - now)
            while len(pending) >= args.concurrency:
                done, pending = concurrent.futures.wait(pending, return_when=concurrent.futures.FIRST_COMPLETED)
                results.extend(future.result() for future in done)
            pending.add(executor.submit(_request, url, args.timeout))
            next_submit += interval
        if pending:
            done, _ = concurrent.futures.wait(pending)
            results.extend(future.result() for future in done)

    elapsed = max(time.monotonic() - started_at, 0.000001)
    latencies = [item[1] for item in results]
    successes = sum(1 for status, _, error in results if status is not None and 200 <= status < 300 and error is None)
    errors = len(results) - successes
    actual_rps = len(results) / elapsed

    output = Path(args.output)
    if not output.is_absolute():
        output = REPO_ROOT / output
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(["request_number", "http_status", "latency_ms", "error"])
        for number, (status, latency, error) in enumerate(results, start=1):
            writer.writerow([number, status if status is not None else "NO_RESPONSE", round(latency, 2), error or ""])

    print("\nLoad-test summary")
    print(f"Requests completed : {len(results)}")
    print(f"2xx responses      : {successes}")
    print(f"Errors/non-2xx     : {errors}")
    print(f"Actual throughput  : {actual_rps:.2f} requests/second")
    print(f"Latency p50        : {_percentile(latencies, 50)} ms")
    print(f"Latency p95        : {_percentile(latencies, 95)} ms")
    print(f"Latency max        : {max(latencies):.2f} ms" if latencies else "Latency max        : n/a")
    print(f"Evidence CSV       : {output}")
    print("Note: this is HTTP request load, not Kafka event throughput or a validated 5,000 events/sec benchmark.")
    return 0 if results and errors == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
