"""Compare identical bursts of dashboard reads with and without snapshot reuse."""
import json
from concurrent.futures import ThreadPoolExecutor
from statistics import median
from time import perf_counter

from pymongo import MongoClient

from dashboard import SnapshotCache, snapshot
from events import MONGO


def measure(pool, db, cached, viewers=10):
    def read(minutes):
        return snapshot(db, minutes)

    # Start every burst cold. The first database read is included in the timing.
    cache = SnapshotCache(read)

    def fetch(_):
        if cached:
            return cache.get(10)
        return json.dumps(read(10), default=lambda dt: dt.isoformat(), allow_nan=False).encode()

    start = perf_counter()
    responses = list(pool.map(fetch, range(viewers)))
    elapsed_ms = 1000 * (perf_counter() - start)
    for response in responses:
        data = json.loads(response)
        if not data["feed"]:
            raise RuntimeError("Run the smoke test first and leave the producer running.")
        assert sum(data["mix"].values()) == sum(b["total"] for b in data["series"])
    return elapsed_ms


if __name__ == "__main__":
    with MongoClient(MONGO, tz_aware=True, serverSelectionTimeoutMS=2500) as client, ThreadPoolExecutor(10) as pool:
        samples = {"independent": [], "shared": []}
        for i in range(6):
            for name in (list(samples) if i % 2 == 0 else list(reversed(samples))):
                elapsed = measure(pool, client.fraud, name == "shared")
                if i:
                    samples[name].append(elapsed)
        print("10 simultaneous 10-minute dashboard reads, excluding browser and HTTP")
        for name, timings in samples.items():
            print(f"{name}: median {median(timings):.2f} ms, range {min(timings):.2f}–{max(timings):.2f} ms")
