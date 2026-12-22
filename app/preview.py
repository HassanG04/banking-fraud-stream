"""Browser demonstration only. The Docker pipeline never uses this data source."""
import random
import threading
from collections import Counter, deque
from datetime import datetime, timedelta, timezone
from time import sleep

from events import transaction


class Preview:
    def __init__(self, actions):
        self.actions = actions
        self.rows = deque(maxlen=3601)
        self.lock = threading.Lock()
        self.rng = random.Random(7142)
        threading.Thread(target=self.produce, daemon=True).start()

    def produce(self):
        while True:
            event = transaction(self.rng, self.rng.random() < 0.08)
            # A transparent UI fixture, independent of the generator label.
            signal = event["V4"] - event["V10"] - event["V12"] - event["V14"]
            score = min(1.0, max(0.0, signal / 20))
            priority = "Urgent" if score >= .9 else "Review" if score >= .5 else "Routine"
            row = {"_id": event["transaction_id"], "source": "preview", "model": "Preview rule",
                   "Amount": event["Amount"], "score": score, "priority": priority,
                   "action": self.actions[priority], "received_at": datetime.now(timezone.utc)}
            with self.lock:
                self.rows.appendleft(row)
            sleep(.5)

    def snapshot(self, minutes):
        with self.lock:
            now = datetime.now(timezone.utc)
            first = now.replace(second=0, microsecond=0) - timedelta(minutes=minutes - 1)
            rows = [row for row in self.rows if first <= row["received_at"] <= now]
        series = [{"time": first + timedelta(minutes=i), "total": 0, "alerts": 0}
                  for i in range(minutes)]
        alerts = []
        for row in rows:
            bucket = series[int((row["received_at"] - first).total_seconds() // 60)]
            bucket["total"] += 1
            if row["priority"] != "Routine":
                alerts.append(row)
                bucket["alerts"] += 1
        return {"preview": True, "as_of": now, "series": series, "feed": rows[:12],
                "queue": sorted(alerts, key=lambda row: -row["score"])[:8],
                "mix": Counter(row["priority"] for row in rows), "rejected": 0,
                "flagged_amount": sum(row["Amount"] for row in alerts)}
