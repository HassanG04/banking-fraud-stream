"""Wire contract and synthetic source for a repeatable classroom demonstration."""
import random
import uuid

COMPONENTS = [f"V{i}" for i in range(1, 29)]
FEATURES = COMPONENTS + ["Amount", "relative_hour", "relative_hour_sin",
                         "relative_hour_cos", "Amount_log"]
TOPIC = "transactions"
BROKER = "kafka:9092"
MONGO = "mongodb://mongo:27017"


def sample(rng, unusual):
    values = {key: round(rng.gauss(0, 1), 5) for key in COMPONENTS}
    if unusual:
        for key, shift in {"V4": 4, "V10": -4, "V12": -5, "V14": -6}.items():
            values[key] += shift
    return dict(values, Time=float(rng.randrange(172800)),
                Amount=round(min(9000, rng.lognormvariate(4.3, 1.15)), 2))


def transaction(rng, unusual, source="simulator"):
    return dict(sample(rng, unusual), transaction_id=str(uuid.uuid4()), source=source)


def training_rows():
    rng = random.Random(7142)
    for index in range(1200):
        unusual = index % 6 == 0
        yield dict(sample(rng, unusual), label=float(unusual))
