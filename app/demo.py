"""Send two contrasting events, then trace their actual Kafka and MongoDB records."""
import argparse
import json
import random
import time
import urllib.request
from datetime import datetime

from pymongo import MongoClient
from events import MONGO, TOPIC, transaction
from producer import connect, publish


def wait_for(check, description, timeout=180):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(1)
    raise SystemExit(f"Timed out waiting for {description}. Inspect docker compose logs processor.")


def read_dashboard(minutes):
    with urllib.request.urlopen(f"http://dashboard:8501/api/live?minutes={minutes}", timeout=10) as response:
        live = json.load(response)
    if live.get("preview") or len(live["series"]) != minutes:
        raise RuntimeError("Unexpected source or window size")
    total = sum(b["total"] for b in live["series"])
    alerts = sum(b["alerts"] for b in live["series"])
    mix = live["mix"]
    if total != sum(mix.values()) or alerts != mix.get("Urgent", 0) + mix.get("Review", 0):
        raise RuntimeError("Dashboard chart and review totals disagree")
    if any(r["priority"] == "Routine" or not r["action"] for r in live["queue"]):
        raise RuntimeError("Invalid review queue")
    return live


def run(smoke):
    db = MongoClient(MONGO, serverSelectionTimeoutMS=5000).fraud
    client = connect()
    rng = random.Random(12)
    cases = []
    try:
        for name, unusual, amount in [("typical", False, 34.50), ("unusual", True, 825.00)]:
            event = transaction(rng, unusual, "presentation")
            event["transaction_id"] = name + "-" + event["transaction_id"]
            event["Amount"] = amount
            meta = publish(client, event)
            print(f"Kafka {meta.topic}[{meta.partition}] offset {meta.offset}  {event['transaction_id']}")
            cases.append((event, meta))
        if smoke:
            publish(client, cases[0][0])
            bad = client.send(TOPIC, partition=cases[0][1].partition, key="invalid-demo",
                              value={"Amount": -1}).get(timeout=30)
    finally:
        client.close()

    for event, meta in cases:
        key = event["transaction_id"]
        row = wait_for(lambda: db.events.find_one({"_id": key}), key)
        if (row["partition"], row["offset"]) != (meta.partition, meta.offset):
            raise RuntimeError("Stored record does not match the first acknowledged Kafka offset")
        print(f"MongoDB {key}  {row['model']}  score={row['score']:.3f}  {row['priority']}")
        if smoke and row["model"] == "Demo MLlib LR v1":
            expected = "Routine" if key.startswith("typical-") else "Urgent"
            if row["priority"] != expected:
                raise RuntimeError(f"Expected {expected} for {key}")
    if smoke:
        wait_for(lambda: db.rejected.find_one({"_id": f"{TOPIC}-{bad.partition}-{bad.offset}"}),
                 "malformed event quarantine")
        first_event, first_meta = cases[0]
        original = db.events.find_one({"_id": first_event["transaction_id"]})
        if original["offset"] != first_meta.offset:
            raise RuntimeError("Duplicate delivery replaced the original score")
    live = read_dashboard(10)
    if not live["feed"] or not any(b["total"] for b in live["series"]):
        raise RuntimeError("Dashboard has no live activity")
    if smoke:
        read_dashboard(5)
        read_dashboard(30)
        first = live["feed"][0]["received_at"]

        def advancing():
            current = read_dashboard(10)
            if not current["feed"]:
                return None
            latest = current["feed"][0]["received_at"]
            age = (datetime.fromisoformat(current["as_of"]) - datetime.fromisoformat(latest)).total_seconds()
            if latest > first and 0 <= age < 20:
                print(f"Feed advanced. Latest Kafka event age at snapshot: {age:.2f} s")
                return current
        live = wait_for(advancing, "a fresh dashboard event from the running producer", timeout=90)
    print("Dashboard snapshot:", live["as_of"], "| review workload:", live["mix"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--smoke", action="store_true", help="Also exercise duplicate and invalid records")
    run(parser.parse_args().smoke)
