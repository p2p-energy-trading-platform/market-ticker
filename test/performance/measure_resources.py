import json
import os
import re
import subprocess
import tempfile
import time
from pathlib import Path

root = Path(__file__).resolve().parents[2]

images = {
    "timescale/timescaledb:latest-pg16": "TimescaleDB",
    "confluentinc/cp-kafka:7.7.0": "Kafka",
    "redis:7-alpine": "Redis",
}

def containers():
    result = subprocess.check_output(
        [
            "docker", "ps",
            "--format", "{{.ID}}\t{{.Image}}",
        ],
        text=True,
    )

    return dict(
        line.split("\t", 1)
        for line in result.splitlines()
    )

def memory_mib(value):
    raw = value.split("/")[0].strip()

    match = re.fullmatch(
        r"([\d.]+)\s*(B|KiB|MiB|GiB|TiB)",
        raw,
    )

    if not match:
        raise ValueError(f"Unknown memory format: {raw}")

    factors = {
        "B": 1 / 1048576,
        "KiB": 1 / 1024,
        "MiB": 1,
        "GiB": 1024,
        "TiB": 1048576,
    }

    return float(match[1]) * factors[match[2]]

existing = set(containers())

peaks = {
    role: {"cpu": 0.0, "memory": 0.0, "samples": 0}
    for role in images.values()
}

with tempfile.TemporaryDirectory() as directory:
    binary = Path(directory) / "ticker-performance.test"

    subprocess.run(
        [
            "go", "test", "-c",
            "-tags", "integration performance",
            "-o", str(binary),
            "./test/integration",
        ],
        cwd=root,
        check=True,
    )

    process = subprocess.Popen(
        [
            str(binary),
            "-test.run",
            "^TestMarketTicker(StoreLoad|KafkaRedisLoad)$",
            "-test.v",
            "-test.timeout=8m",
        ],
        cwd=root / "test/integration",
    )

    peak_rss = 0.0
    clock_ticks = os.sysconf("SC_CLK_TCK")
    started = time.monotonic()
    last_cpu = 0.0

    try:
        while process.poll() is None:
            try:
                status = Path(
                    f"/proc/{process.pid}/status"
                ).read_text()

                match = re.search(r"VmHWM:\s+(\d+)", status)

                if match:
                    peak_rss = max(
                        peak_rss, int(match[1]) / 1024
                    )

                stat = Path(
                    f"/proc/{process.pid}/stat"
                ).read_text().rsplit(")", 1)[1].split()

                cpu_seconds = (
                    int(stat[11]) + int(stat[12])
                ) / clock_ticks

                last_cpu = (
                    cpu_seconds
                    / max(time.monotonic() - started, 0.001)
                    * 100
                )

            except (FileNotFoundError, ProcessLookupError):
                pass

            active = {
                cid: images[image]
                for cid, image in containers().items()
                if cid not in existing and image in images
            }

            if active:
                try:
                    result = subprocess.run(
                        [
                            "docker", "stats", "--no-stream",
                            "--format", "{{json .}}",
                            *active,
                        ],
                        capture_output=True,
                        text=True,
                        timeout=10,
                    )

                    for line in result.stdout.splitlines():
                        row = json.loads(line)

                        role = active.get(row["ID"][:12])

                        if role is None:
                            continue

                        cpu = float(row["CPUPerc"].rstrip("%"))
                        memory = memory_mib(row["MemUsage"])

                        peak = peaks[role]

                        peak["cpu"] = max(peak["cpu"], cpu)
                        peak["memory"] = max(
                            peak["memory"], memory
                        )
                        peak["samples"] += 1

                except subprocess.TimeoutExpired:
                    pass

            time.sleep(0.5)

    finally:
        if process.poll() is None:
            process.terminate()

        exit_code = process.wait()

print("\n=== Resource measurement summary ===")

print(f"Ticker test process peak RSS: {peak_rss:.2f} MiB")
print(f"Ticker test process average CPU: approximately {last_cpu:.2f}%")

for role, peak in peaks.items():
    if peak["samples"] == 0:
        print(f"{role}: No samples collected")
        continue

    print(
        f"{role}: "
        f"peak sampled CPU={peak['cpu']:.2f}% "
        f"peak sampled memory={peak['memory']:.2f} MiB "
        f"samples={peak['samples']}"
    )

raise SystemExit(exit_code)
