# Banking fraud monitoring

A live fraud-review dashboard for the Phase 1 banking fraud project. A transaction simulator publishes JSON to Kafka. Spark Structured Streaming scores each event with MLlib and writes the result to MongoDB. The browser refreshes the MongoDB-backed dashboard every two seconds.

## Phase 2 deliverables

| Requirement | Implementation |
| --- | --- |
| Public GitHub repository | [HassanG04/banking-fraud-stream](https://github.com/HassanG04/banking-fraud-stream), branch `main` |
| Kafka streaming pipeline | [producer.py](app/producer.py) → Kafka → [Spark Structured Streaming + MLlib](app/stream.py) → MongoDB |
| Real-time dashboard | [Dashboard API](app/dashboard.py) and [browser UI](app/static/index.html), refreshed every two seconds from stored scores |
| Insights and corrective actions | Transaction volume, alert rate, flagged value, urgent workload, priority queue and suggested analyst actions |
| Reproducible setup | [compose.yaml](compose.yaml) and [Docker images](docker/) |
| Small code demo and verification | [demo.py](app/demo.py), the presentation below, and [GitHub Actions smoke test](https://github.com/HassanG04/banking-fraud-stream/actions/workflows/stream-demo.yml) |

```mermaid
flowchart LR
    P[Python transaction producer] --> K[Kafka: transactions topic]
    K --> S[Spark Structured Streaming / MLlib]
    S --> M[MongoDB: scores and rejected records]
    M --> A[Python dashboard API]
    A --> D[Browser dashboard: 2-second refresh]
```

The source events are synthetic, but Kafka ingestion, Spark scoring, MongoDB writes and dashboard reads run through the actual services. No separate website hosting is required. The dashboard is a local web application.

## Run on Windows 11

### 1. Prepare Docker

Install [Docker Desktop for Windows](https://docs.docker.com/desktop/setup/install/windows-install/), using its [WSL 2 backend](https://docs.docker.com/desktop/features/wsl/). Complete any WSL installation or restart requested by Docker. Open Docker Desktop and wait until the engine is running. Use **Linux containers**, not Windows containers.

Allow roughly 4 GB of available Docker memory for this small demo; more helps with the initial build. Internet access is required for container images, Python packages and the Spark Kafka connector. Python, Java, Kafka, Spark and MongoDB do **not** need separate installation on Windows.

Open **PowerShell** and check:

```powershell
docker version
docker compose version
docker info --format '{{.OSType}}'
```

`docker version` must include a Server section, and the last command must print `linux`. If the engine is stopped, open Docker Desktop before continuing.

### 2. Get the project

With Git installed:

```powershell
git clone https://github.com/HassanG04/banking-fraud-stream.git
cd banking-fraud-stream
```

Alternatively, select **Code → Download ZIP** on GitHub, extract it, and open PowerShell inside the extracted `banking-fraud-stream-main` folder. In either case, `Get-ChildItem compose.yaml` must find the file in your current folder.

### 3. Start the stack

```powershell
docker compose config --quiet
docker compose up --build -d
docker compose ps -a
```

The first build can take several minutes, depending on the connection and machine. Kafka and MongoDB should become healthy; `producer`, `processor` and `dashboard` should be running. `topic` is a one-time initializer and should show **Exited (0)**.

### 4. Open the real-time dashboard

Open **http://localhost:8501** in your browser. Wait for the first scored batch; the processor trains its small demo model at startup. The status should become **Live**, and the live feed and counts should change without reloading the page. Switch between **Priority queue** and **Live feed**, and try the 5-, 10- and 30-minute windows.

Only the dashboard port is published, and only on your own machine. The other services communicate over Docker's internal network.

### 5. Run the code demonstration and smoke test

Run these from the same project folder in a second PowerShell window if needed:

```powershell
# Publish two traceable cases and show their Kafka offsets and stored model scores.
docker compose exec -T producer python demo.py

# Also test duplicate handling, malformed-record quarantine and the dashboard API.
docker compose exec -T producer python demo.py --smoke
```

Both commands should finish with `Dashboard snapshot:` and exit successfully. With the default model, the typical case must be **Routine** and the unusual case **Urgent**. The smoke test exits with an error if its checks fail. It can wait up to three minutes per processing check.

### 6. Stop or restart

```powershell
docker compose down
# Start again later; existing Kafka, MongoDB and checkpoint volumes are retained.
docker compose up -d
```

To intentionally erase all demo history and checkpoints for a clean demonstration, use `docker compose down --volumes`, then start again. This deletes this Compose project's named volumes; it is not needed for an ordinary stop.

## Quick start on Linux or macOS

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

The [Streaming demo workflow](https://github.com/HassanG04/banking-fraud-stream/actions/workflows/stream-demo.yml) builds the stack on a GitHub-hosted Linux runner and runs the same smoke test. A green run is end-to-end evidence for the commit shown on that run. A queued or running workflow is not a passing result.

| Symptom | What to check |
| --- | --- |
| `docker` is not recognized | Install Docker Desktop, then reopen PowerShell. |
| Cannot find `dockerDesktopLinuxEngine` or cannot connect to the daemon | Start Docker Desktop; wait for its Linux engine, then rerun `docker version`. |
| `no configuration file provided` | Change into the extracted/cloned folder containing `compose.yaml`. |
| Build fails while downloading packages or resolving Maven dependencies | Restore internet access, inspect the specific download error, then rerun `docker compose up --build -d`. |
| Port 8501 is already in use | Stop the conflicting local service, or change the port mapping to `127.0.0.1:8502:8501` and browse to `http://localhost:8502`. |
| Dashboard says Awaiting events or Stream delayed | Run `docker compose ps -a`, then `docker compose logs --tail=100 producer processor`. Initial model training takes time. |
| Dashboard says Disconnected | Check `docker compose logs --tail=100 dashboard mongo`. |
| A container exits or is killed | Inspect its logs and Docker's memory availability, then restart with `docker compose up -d`. |
| Kafka offsets are unavailable after a long shutdown | Kafka retains data for 24 hours. For this disposable demo, a deliberate volume reset as described above starts a fresh stream. |

The default synthetic model demonstrates the pipeline; it does not establish real-world fraud-detection performance. Recommended actions are displayed for an analyst and are not automatically executed. The Phase 1 notebook and fitted-model instructions above describe the separate model evaluation and optional integration.
