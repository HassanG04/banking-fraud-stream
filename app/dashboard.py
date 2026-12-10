import json
import logging
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from pymongo import MongoClient
from pymongo.errors import PyMongoError
from events import MONGO

STATIC = Path(__file__).parent / "static"
FILES = {"/": ("index.html", "text/html"), "/app.css": ("app.css", "text/css"),
         "/app.js": ("app.js", "text/javascript")}
ACTIONS = {"Urgent": "Verify with the cardholder", "Review": "Inspect transaction context",
           "Routine": "Continue monitoring"}
db = MongoClient(MONGO, tz_aware=True, serverSelectionTimeoutMS=2500).fraud


def snapshot(minutes):
    now = datetime.now(timezone.utc)
    # Include the current partial minute; all displayed buckets use Kafka append time.
    last = now.replace(second=0, microsecond=0)
    first = last - timedelta(minutes=minutes - 1)
    window = {"received_at": {"$gte": first, "$lte": now}}
    flagged = {"$ne": ["$priority", "Routine"]}
    facets = {
        "series": [{"$group": {"_id": {"$dateTrunc": {"date": "$received_at", "unit": "minute"}},
                               "total": {"$sum": 1}, "alerts": {"$sum": {"$cond": [flagged, 1, 0]}},
                               "amount": {"$sum": {"$cond": [flagged, "$Amount", 0]}}}}],
        "mix": [{"$group": {"_id": "$priority", "count": {"$sum": 1}}}],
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
    return {"as_of": now, "series": series, "mix": {r["_id"]: r["count"] for r in data["mix"]},
            "flagged_amount": sum(r["amount"] for r in buckets.values()),
            "rejected": db.rejected.count_documents(window), "feed": data["feed"], "queue": data["queue"]}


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
            payload = json.dumps(snapshot(int(minutes)), default=lambda dt: dt.isoformat())
            self.reply(200, "application/json", payload.encode())
        except PyMongoError:
            logging.exception("Dashboard snapshot failed")
            self.reply(503, "application/json", b'{"error":"Storage unavailable"}')

    def reply(self, code, mime, body):
        self.send_response(code)
        self.send_header("Content-Type", mime + "; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8501), Handler).serve_forever()
