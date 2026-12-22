import json
import logging
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from events import MONGO

STATIC = Path(__file__).parent / "static"
FILES = {"/": ("index.html", "text/html"), "/app.css": ("app.css", "text/css"),
         "/app.js": ("app.js", "text/javascript")}
ACTIONS = {"Urgent": "Verify with the cardholder", "Review": "Inspect transaction context",
           "Routine": "Continue monitoring"}


def snapshot(db, minutes):
    now = datetime.now(timezone.utc)
    # Include the current partial minute; all displayed buckets use Kafka append time.
    last = now.replace(second=0, microsecond=0)
    first = last - timedelta(minutes=minutes - 1)
    window = {"received_at": {"$gte": first, "$lte": now}}
    flagged = {"$ne": ["$priority", "Routine"]}
    facets = {
        "series": [{"$group": {"_id": {"$dateTrunc": {"date": "$received_at", "unit": "minute"}},
                               "total": {"$sum": 1}, "alerts": {"$sum": {"$cond": [flagged, 1, 0]}},
                               "urgent": {"$sum": {"$cond": [{"$eq": ["$priority", "Urgent"]}, 1, 0]}},
                               "amount": {"$sum": {"$cond": [flagged, "$Amount", 0]}}}}],
        "feed": [{"$sort": {"received_at": -1, "_id": 1}}, {"$limit": 12}],
        "queue": [{"$match": {"priority": {"$in": ["Review", "Urgent"]}}},
                  {"$sort": {"score": -1, "received_at": -1}}, {"$limit": 8}]
    }
    data = next(db.events.aggregate([{"$match": window}, {"$facet": facets}]))
    buckets = {row["_id"]: row for row in data["series"]}
    series = []
    for index in range(minutes):
        minute = first + timedelta(minutes=index)
        row = buckets.get(minute, {})
        series.append({"time": minute.isoformat(), "total": row.get("total", 0),
                       "alerts": row.get("alerts", 0)})
    for row in data["feed"] + data["queue"]:
        row["action"] = ACTIONS[row["priority"]]
    alerts = sum(b["alerts"] for b in series)
    urgent = sum(r["urgent"] for r in buckets.values())
    mix = {"Urgent": urgent, "Review": alerts - urgent, "Routine": sum(b["total"] for b in series) - alerts}
    return {"as_of": now, "series": series, "mix": mix,
            "flagged_amount": sum(r["amount"] for r in buckets.values()),
            "rejected": db.rejected.count_documents(window), "feed": data["feed"], "queue": data["queue"]}


class SnapshotCache:
    """Share a response across concurrent viewers of the same window."""
    def __init__(self, read):
        self.read = read
        self.entries = {}
        self.locks = {minutes: threading.Lock() for minutes in (5, 10, 30)}

    def get(self, minutes):
        with self.locks[minutes]:
            expires, payload = self.entries.get(minutes, (0, None))
            if time.monotonic() >= expires:
                data = self.read(minutes)
                payload = json.dumps(data, default=lambda dt: dt.isoformat(), allow_nan=False).encode()
                self.entries[minutes] = time.monotonic() + 0.5, payload
            return payload


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        url = urlsplit(self.path)
        if url.path in FILES:
            filename, mime = FILES[url.path]
            return self.reply(200, mime, (STATIC / filename).read_bytes())
        if url.path != "/api/live":
            return self.send_error(404)
        minutes = parse_qs(url.query).get("minutes", ["10"])[0]
        if minutes not in {"5", "10", "30"}:
            return self.send_error(400, "Choose 5, 10 or 30 minutes")
        try:
            payload = self.server.snapshots.get(int(minutes))
        except self.server.storage_error:
            logging.exception("Dashboard snapshot failed")
            return self.reply(503, "application/json", b'{"error":"Storage unavailable"}')
        self.reply(200, "application/json", payload)

    def reply(self, code, mime, body):
        self.send_response(code)
        self.send_header("Content-Type", mime + "; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)


def serve(address, read, storage_error=OSError):
    with ThreadingHTTPServer(address, Handler) as server:
        server.snapshots = SnapshotCache(read)
        server.storage_error = storage_error
        server.serve_forever()


if __name__ == "__main__":
    if sys.argv[1:] == ["--preview"]:
        from preview import Preview
        serve(("127.0.0.1", 8502), Preview(ACTIONS).snapshot)
    elif len(sys.argv) == 1:
        from pymongo import MongoClient
        from pymongo.errors import PyMongoError
        db = MongoClient(MONGO, tz_aware=True, serverSelectionTimeoutMS=2500).fraud
        serve(("0.0.0.0", 8501), lambda minutes: snapshot(db, minutes), PyMongoError)
    else:
        raise SystemExit("Usage: python dashboard.py [--preview]")
