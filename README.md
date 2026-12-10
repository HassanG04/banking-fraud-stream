# Banking fraud monitoring

A live fraud-review dashboard for the Phase 1 banking fraud project. A transaction simulator publishes JSON to Kafka. Spark Structured Streaming scores each event with MLlib and writes the result to MongoDB. The browser refreshes the MongoDB-backed dashboard every two seconds.

## Run the demo

Install Docker with Compose and start its Linux container engine. Allow about 4 GB of Docker memory. The first build needs internet access for images, Python packages and Spark’s Kafka connector.

```sh
docker compose up --build -d
```

Open [the live dashboard](http://localhost:8501). It initially shows “Awaiting events” while the processor trains the small demo model and catches up with Kafka. The simulator sends about two transactions per second. Only the dashboard port is published, on the local machine.

```sh
docker compose exec producer python demo.py
```

### Two-minute presentation

1. Open **Live feed** and watch the transaction count and minute bars change. The orange part of a bar counts flagged transactions within the total. The window includes the current partial minute.
2. Show the `publish` call in [producer.py](app/producer.py) and the `readStream`, `score`, and `foreachBatch` calls in [stream.py](app/stream.py). Run the demo command above. It publishes a typical €34.50 transaction and an unusual €825 transaction with unique IDs, then prints the acknowledged Kafka partition/offset, the stored model scores and the dashboard snapshot.
3. Open **Priority queue**. With the bundled model, the unusual demo transaction should be urgent. Its recommended action is to verify with the cardholder. Review-tier transactions call for inspecting the transaction context. These are analyst recommendations. The demo does not place holds, contact customers, or record completed investigations.
4. Show **flagged amount** and **alert rate** to explain how much value and analyst workload the model selects for review. A flagged amount measures exposure selected for review. Confirmed fraud, prevented losses, precision and recall require outcome labels.

### Data and model

The [completed Phase 1 notebook](BigData_Phase1_Fraud_Detection_Improved.ipynb) contains the real Worldline/ULB card dataset study, the synthetic Spark study, and their measured evaluations. This repository does not redistribute the original transaction CSV. The Phase 2 simulator sends `Time`, `Amount` in euros and anonymised components `V1` to `V28`, plus a unique transaction ID and source. Kafka supplies the ingestion timestamp. `Time` represents relative seconds in the source feature space, independent of the live clock.

Spark uses the notebook’s 33 features in the same order. These include relative hour, its sine and cosine, and log-transformed amount. The default MLlib logistic regression fits 1,200 seeded synthetic examples at startup. The live generator uses separate draws with unusual patterns deliberately overrepresented for visibility. Its labels never enter Kafka or the scoring inputs. The notebook’s real-data winner was XGBoost. Its measured metrics and decision threshold belong to that Phase 1 evaluation.

| Model score | Dashboard priority | Suggested action |
| --- | --- | --- |
| Below 0.50 | Routine | Continue monitoring |
| 0.50 to below 0.90 | Review | Inspect transaction context |
| 0.90 and above | Urgent | Verify with the cardholder |

These illustrative thresholds apply to the positive-class model score. The dashboard shows model provenance, counts in the selected window, and the highest-scoring alerts. It indicates delayed input after 20 seconds and reports failed database reads separately. The last snapshot time stays visible during a connection failure.

### Use a fitted Phase 1 MLlib model

After the notebook’s Spark classification cell has run, execute this in the same Spark session. It exports the fitted assembler, scaler and logistic regression together.

```python
from pyspark.ml import PipelineModel

PipelineModel(stages=[
    assembler, scale_model, spark_models["Spark Logistic Regression"]
]).write().save("phase1-lr")
```

Copy the entire exported directory to `models/phase1-lr` beside `compose.yaml`. Put `PHASE1_MODEL=/models/phase1-lr` in a local `.env` file and run `docker compose up -d processor`. An invalid path fails startup explicitly. Existing scored records retain their original model identity. Use a distinct directory name for each exported model.

### Storage and recovery

- Kafka uses a single-node KRaft broker and a two-partition `transactions` topic. Spark consumes up to 500 offsets per micro-batch with a three-second processing trigger. End-to-end latency includes batch execution and the dashboard refresh.
- MongoDB stores scored documents in `fraud.events`, keyed by transaction ID. Insert-only upserts keep the first stored result on duplicate delivery or checkpoint replay. Invalid payloads go to `fraud.rejected`, keyed by Kafka topic, partition and offset. The quality counter uses the same time window as the chart.
- Named volumes retain Kafka data, Spark checkpoints and MongoDB records across `docker compose down` and subsequent starts. Kafka retains messages for 24 hours. Restart within retention to replay outstanding offsets. The simulator is intended for short local demos and MongoDB keeps the scored history.

### Verification and troubleshooting

```sh
docker compose config --quiet
docker compose ps -a
docker compose exec producer python demo.py --smoke
docker compose logs --tail=60 processor
docker compose down
```

The smoke command sends two identifiable cases, a duplicate and a malformed event. It checks first-offset preservation, the bundled model’s expected priorities, quarantine and the dashboard API. It waits up to three minutes per processing check and exits with an error on failure. The `topic` service is a one-time initializer and should exit with status 0. If Compose cannot reach the daemon, start Docker Desktop’s Linux engine before running the stack.
