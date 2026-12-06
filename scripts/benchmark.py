#!/usr/bin/env python3
"""Async HTTP/1.1 keep-alive load generator for API Gateway benchmarks."""

import argparse
import asyncio
import json
import statistics
import time
import urllib.parse
from collections import Counter


def percentile(sorted_vals: list[float], p: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = (len(sorted_vals) - 1) * (p / 100.0)
    lo = int(idx)
    hi = min(lo + 1, len(sorted_vals) - 1)
    frac = idx - lo
    return sorted_vals[lo] * (1.0 - frac) + sorted_vals[hi] * frac


async def read_http_response(reader: asyncio.StreamReader) -> tuple[int, dict[str, str], bool]:
    status_line = await reader.readline()
    if not status_line:
        raise EOFError("empty status line")
    parts = status_line.decode("latin-1").strip().split(" ", 2)
    status = int(parts[1])

    headers: dict[str, str] = {}
    while True:
        line = await reader.readline()
        if not line or line in (b"\r\n", b"\n"):
            break
        decoded = line.decode("latin-1").rstrip("\r\n")
        if ":" in decoded:
            k, v = decoded.split(":", 1)
            headers[k.strip().lower()] = v.strip()

    should_close = headers.get("connection", "").lower() == "close"

    if headers.get("transfer-encoding", "").lower() == "chunked":
        while True:
            size_line = await reader.readline()
            size_hex = size_line.split(b";", 1)[0].strip()
            chunk_len = int(size_hex, 16)
            if chunk_len == 0:
                while True:
                    trailer = await reader.readline()
                    if not trailer or trailer in (b"\r\n", b"\n"):
                        break
                break
            await reader.readexactly(chunk_len)
            await reader.readexactly(2)
    elif "content-length" in headers:
        length = int(headers["content-length"])
        if length > 0:
            await reader.readexactly(length)
    else:
        should_close = True

    return status, headers, should_close


async def worker(
    host: str,
    port: int,
    raw_request: bytes,
    counter_state: dict,
    total_target: int,
    latencies_ms: list[float],
    status_counts: Counter,
    gateway_counts: Counter,
    upstream_counts: Counter,
    errors: list[str],
) -> None:
    reader = None
    writer = None

    try:
        while True:
            idx = counter_state["next"]
            if idx >= total_target:
                break
            counter_state["next"] = idx + 1

            t0 = time.perf_counter()
            try:
                if writer is None or writer.is_closing():
                    reader, writer = await asyncio.open_connection(host, port)
                writer.write(raw_request)
                await writer.drain()
                status, headers, should_close = await read_http_response(reader)
                elapsed_ms = (time.perf_counter() - t0) * 1000.0
                latencies_ms.append(elapsed_ms)
                status_counts[str(status)] += 1
                if "x-gateway-instance" in headers:
                    gateway_counts[headers["x-gateway-instance"]] += 1
                if "x-upstream-node" in headers:
                    upstream_counts[headers["x-upstream-node"]] += 1
                if should_close:
                    writer.close()
                    writer = None
                    reader = None
            except Exception as exc:
                status_counts["error"] += 1
                if len(errors) < 10:
                    errors.append(str(exc))
                if writer is not None:
                    writer.close()
                writer = None
                reader = None
    finally:
        if writer is not None:
            writer.close()


async def run_benchmark(args: argparse.Namespace) -> dict:
    parsed = urllib.parse.urlsplit(args.url)
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or 80
    path = parsed.path or "/"
    if parsed.query:
        path = f"{path}?{parsed.query}"

    header_lines = [
        f"GET {path} HTTP/1.1",
        f"Host: {parsed.netloc}",
        "Connection: keep-alive",
        "User-Agent: acsa-benchmark/1.0",
    ]
    for h in args.header:
        header_lines.append(h)
    raw_request = ("\r\n".join(header_lines) + "\r\n\r\n").encode("latin-1")

    counter_state = {"next": 0}
    latencies_ms: list[float] = []
    status_counts: Counter = Counter()
    gateway_counts: Counter = Counter()
    upstream_counts: Counter = Counter()
    errors: list[str] = []

    t_start = time.perf_counter()
    tasks = [
        asyncio.create_task(
            worker(
                host,
                port,
                raw_request,
                counter_state,
                args.requests,
                latencies_ms,
                status_counts,
                gateway_counts,
                upstream_counts,
                errors,
            )
        )
        for _ in range(args.concurrency)
    ]
    await asyncio.gather(*tasks)
    total_secs = time.perf_counter() - t_start

    latencies_ms.sort()
    ok_requests = len(latencies_ms)
    rps = args.requests / total_secs if total_secs > 0 else 0.0

    result = {
        "url": args.url,
        "requests": args.requests,
        "concurrency": args.concurrency,
        "duration_secs": round(total_secs, 4),
        "rps": round(rps, 2),
        "latency_ms": {
            "min": round(latencies_ms[0], 3) if ok_requests else 0.0,
            "avg": round(statistics.fmean(latencies_ms), 3) if ok_requests else 0.0,
            "p50": round(percentile(latencies_ms, 50), 3),
            "p95": round(percentile(latencies_ms, 95), 3),
            "p99": round(percentile(latencies_ms, 99), 3),
            "max": round(latencies_ms[-1], 3) if ok_requests else 0.0,
        },
        "status_codes": dict(sorted(status_counts.items())),
        "gateway_instances": dict(sorted(gateway_counts.items())),
        "upstream_nodes": dict(sorted(upstream_counts.items())),
        "sample_errors": errors,
    }
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description="Async keep-alive load benchmark")
    parser.add_argument("--url", required=True)
    parser.add_argument("--requests", type=int, default=1000)
    parser.add_argument("--concurrency", type=int, default=20)
    parser.add_argument("--header", action="append", default=[])
    parser.add_argument("--json-out", default="")
    args = parser.parse_args()

    result = asyncio.run(run_benchmark(args))
    formatted = json.dumps(result, indent=2)
    print(formatted)
    if args.json_out:
        with open(args.json_out, "w", encoding="utf-8", newline="\n") as f:
            f.write(formatted + "\n")


if __name__ == "__main__":
    main()
