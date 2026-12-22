<p align="center">
  <img src="docs/images/hero-banner.png" alt="Banking Fraud Monitoring — Real-Time Streaming & Machine Learning Pipeline" width="100%" />
</p>

<h1 align="center">Banking Fraud Monitoring</h1>

<p align="center">
  <strong><a href="https://github.com/HassanG04/banking-fraud-stream/raw/refs/heads/main/docs/presentation/DS413-Credit-Fraud-Detection.pptx">Download the final DS413 presentation (.pptx)</a></strong>
  &middot; <a href="#run-the-live-demo">Run the live demo</a>
  &middot; <a href="#two-minute-live-presentation-walkthrough">Two-minute walkthrough</a>
</p>

<p align="center">
  <strong>End-to-end real-time banking fraud detection &amp; operational review platform</strong><br />
  Apache Kafka (KRaft) &middot; Apache Spark Structured Streaming + MLlib &middot; MongoDB &middot; Live Analyst Dashboard
</p>

<p align="center">
  <a href="https://github.com/HassanG04/banking-fraud-stream/actions/workflows/stream-demo.yml">
    <img src="https://github.com/HassanG04/banking-fraud-stream/actions/workflows/stream-demo.yml/badge.svg" alt="Streaming Demo CI" />
  </a>
  <img src="https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white" alt="Python 3.11" />
  <img src="https://img.shields.io/badge/Apache%20Kafka-3.9.1-231F20?logo=apachekafka&logoColor=white" alt="Apache Kafka 3.9.1" />
  <img src="https://img.shields.io/badge/Apache%20Spark-4.0.1-E25A1C?logo=apachespark&logoColor=white" alt="Apache Spark 4.0.1" />
  <img src="https://img.shields.io/badge/MongoDB-7.0-47A248?logo=mongodb&logoColor=white" alt="MongoDB 7.0" />
  <img src="https://img.shields.io/badge/Docker%20Compose-Ready-2496ED?logo=docker&logoColor=white" alt="Docker Compose" />
</p>

<p align="center">
  <a href="#phase-2-deliverables">Deliverables</a> &middot;
  <a href="#system-architecture">Architecture</a> &middot;
  <a href="#real-time-dashboard">Live Dashboard</a> &middot;
  <a href="#business-case">Business Case</a> &middot;
  <a href="#business-model-canvas">Business Model</a> &middot;
  <a href="#optimizing-the-live-dashboard">Dashboard Performance</a> &middot;
  <a href="#run-on-windows-11">Windows 11 Setup</a> &middot;
  <a href="#quick-start-on-linux-or-macos">Linux / macOS</a> &middot;
  <a href="#phase-1-offline-study-and-benchmarks">Phase 1 Study</a> &middot;
  <a href="#verification-and-troubleshooting">Troubleshooting</a>
</p>

---

A live fraud-review dashboard and streaming ML pipeline built on top of the Phase 1 banking fraud detection study. A Python transaction simulator publishes JSON card events to **Apache Kafka**, **Spark Structured Streaming** engineers the 33 Phase 1 features and scores each transaction with **MLlib**, **MongoDB** persists idempotent scores and quarantined malformed records, and a local web dashboard refreshes every two seconds with KPIs, minute-by-minute activity bars, and prioritized analyst actions.

> **Scope note:** The live stream uses synthetic events, while Kafka ingestion, Spark scoring, MongoDB persistence, and dashboard reads all run through the real containerized services. No external website hosting is required — the dashboard runs locally on `http://localhost:8501`.

---

## Run the live demo

Start Docker Desktop in Linux container mode and wait for the engine to start. The first build needs internet access and can take several minutes. No separate Python, Java or Node installation is needed for the Docker demo.

If you already have the project, open a terminal in the folder containing `compose.yaml` and skip the first two commands. Otherwise, run the full block in PowerShell or a Linux or macOS terminal.

```sh
git clone https://github.com/HassanG04/banking-fraud-stream.git
cd banking-fraud-stream
docker compose config --quiet
docker compose up --build -d
docker compose exec -T producer python demo.py --smoke
```

1. **Check the terminal.** The default demo scores the €34.50 payment as **Routine** and the €825 payment as **Urgent**. A successful smoke test prints `Feed advanced.` and `Dashboard snapshot:` before exiting with code 0.
2. **Open [the dashboard](http://localhost:8501).** Look for **Live**, then select **Live feed**. New transaction IDs should appear without reloading the page. The browser checks every two seconds.
3. **Present the two cases again.** Run `docker compose exec -T producer python demo.py` and compare the IDs in the terminal with the feed. Switch to **Priority queue** to see the recommended actions.
4. **Stop the demo** with `docker compose down`. This keeps the stored data and checkpoints. Run `docker compose up -d` to resume.

The dashboard container serves the frontend and API. To rebuild the web service and its dependencies while the rest of the stack is running, use `docker compose up -d --build dashboard`. See [Windows 11 setup](#run-on-windows-11) or [troubleshooting](#verification-and-troubleshooting) if a service fails to start.

For a frontend-only rehearsal with Python 3, run `python app/dashboard.py --preview` and open [localhost:8502](http://localhost:8502). This separate **Preview** uses a simple rule on generated transactions in memory. It cannot validate Kafka, Spark, MongoDB or the trained model. Stop it with Ctrl+C.

## Business case

Card issuers and payment processors have to catch fraud quickly while keeping legitimate payments moving. The [EBA and ECB's 2025 payment fraud report](https://www.ecb.europa.eu/press/intro/publications/pdf/ecb.ebaecb202512.el.pdf#page=34) records €1.329 billion in 2024 fraud losses on cards issued in the EU/EEA. A review team has limited time. Unnecessary alerts cost staff time and can inconvenience legitimate customers.

The offline Phase 1 study illustrates that tradeoff on 56,712 historical transactions, including 95 labeled frauds. The XGBoost threshold was selected using training predictions.

| Decision threshold | Reviews | Frauds flagged | Legitimate payments flagged | Frauds missed |
| --- | ---: | ---: | ---: | ---: |
| 0.50 | 94 | 76 | 18 | 19 |
| 0.72954 | 83 | 75 | 8 | 20 |

The second policy saves 11 reviews and avoids 10 false alarms at the cost of missing one more fraud. It flags €12,136.79 of €16,574.58 in labeled fraud value. Actual savings depend on when investigators intervene, recoveries and who bears the loss. The live demonstration uses a different model and synthetic events. **Flagged amount** is the sum of transactions selected for review in the window, including potential false alarms.

### Business model canvas

Banks and payment providers could pay a monthly subscription plus a fee per 1,000 transactions screened. The service would rank alerts for analysts and include integration and support.

[![AASTMT business model canvas for credit card fraud detection. The nine sections cover customers, partners, operations, costs and revenue. The footer shows historical XGBoost results.](docs/images/AAST-Business-Model.png)](docs/images/AAST-Business-Model.png)

**How to test the business case.** Run a pilot alongside the bank’s existing system. Analysts would review alerts without automatically declining payments. Compare confirmed losses, false alerts per 10,000 legitimate transactions, analyst time and payment approval rates. To estimate net benefit, subtract review, customer friction, integration and operating costs from the additional losses prevented. A pilot would need secure access, audit logs, outcome labels, drift monitoring and validation on recent customer data.

## Phase 2 Deliverables

| Requirement | Implementation |
| --- | --- |
| **Public GitHub repository** | [HassanG04/banking-fraud-stream](https://github.com/HassanG04/banking-fraud-stream), branch `main` |
| **Final presentation** | [Credit Fraud Detection (PowerPoint, 16 slides)](docs/presentation/DS413-Credit-Fraud-Detection.pptx) |
| **Kafka streaming pipeline** | [producer.py](app/producer.py) → Kafka (`transactions`) → [Spark Structured Streaming + MLlib](app/stream.py) → MongoDB |
| **Real-time dashboard** | [Dashboard API](app/dashboard.py) and [browser UI](app/static/index.html), refreshed every 2 seconds from stored scores |
| **Insights and corrective actions** | Transaction volume, alert rate, flagged value, urgent workload, priority queue, and suggested analyst actions |
| **Reproducible setup** | [compose.yaml](compose.yaml) and [Docker images](docker/) |
| **Code demo and verification** | [demo.py](app/demo.py), the two-minute walkthrough below, and [GitHub Actions smoke test](https://github.com/HassanG04/banking-fraud-stream/actions/workflows/stream-demo.yml) |

---

## System Architecture

<p align="center">
  <img src="docs/images/architecture-pipeline.png" alt="Banking Fraud Monitoring End-to-End Streaming Architecture" width="100%" />
</p>

<details>
<summary>View editable Mermaid pipeline diagram</summary>

```mermaid
flowchart LR
    P[Python transaction producer] --> K[Kafka: transactions topic]
    K --> S[Spark Structured Streaming / MLlib]
    S --> M[MongoDB: scores and rejected records]
    M --> A[Python dashboard API]
    A --> D[Browser dashboard: 2-second refresh]
```

</details>

### Repository Structure

```text
banking-fraud-stream/
├── app/
│   ├── events.py                              # Wire schema, 33 feature definitions & synthetic generator
│   ├── producer.py                            # Continuous Kafka producer (~2 transactions/sec)
│   ├── stream.py                              # Spark Structured Streaming + MLlib scoring & MongoDB upsert
│   ├── dashboard.py                           # HTTP API (/api/live) & static web server on port 8501
│   ├── benchmark.py                           # Concurrent dashboard reads with and without caching
│   ├── preview.py                             # Isolated UI rehearsal on port 8502
│   ├── demo.py                                # Traceable presentation cases & end-to-end --smoke test
│   └── static/
│       ├── index.html                         # Fraud Monitor dashboard layout
│       ├── app.css                            # Responsive UI styling
│       └── app.js                             # 2-second polling, SVG chart & queue/feed switching
├── docker/
│   ├── app.Dockerfile                         # Lightweight Python 3.11 image (producer & dashboard)
│   └── spark.Dockerfile                       # PySpark 4.0.1 + OpenJDK 17 + Kafka connector baked in
├── docs/
│   ├── images/                                # Business model, dashboard, benchmarks and model explanations
│   └── presentation/
│       └── DS413-Credit-Fraud-Detection.pptx  # Final course presentation
├── .github/workflows/
│   └── stream-demo.yml                        # Automated CI build & end-to-end smoke test
├── BigData_Phase1_Fraud_Detection_Improved.ipynb  # Complete Phase 1 real-data, 3 GiB Spark & SHAP study
├── compose.yaml                               # Multi-container orchestration (Kafka, MongoDB, Spark, App)
└── README.md
```

---

## Real-Time Dashboard

The local web UI at `http://localhost:8501` polls `/api/live?minutes=5|10|30` every two seconds and displays real-time operational health, transaction throughput, risk-tier mix, and model provenance.

### Priority Queue View
*Highlights window KPIs (scored volume, alert rate, flagged EUR exposure, urgent count), per-minute volume vs. alert bars, review workload breakdown, and the highest-scoring alerts awaiting analyst review.*

<p align="center">
  <img src="docs/images/dashboard-priority-queue.png" alt="Fraud Monitor Dashboard — Priority Queue View" width="100%" />
</p>

### Live Feed View
*Chronological stream of the latest scored transactions across risk tiers — including traceable `typical-` (€34.50, Routine) and `unusual-` (€825.00, Urgent) presentation cases alongside model provenance and rejected-record counts.*

<p align="center">
  <img src="docs/images/dashboard-live-feed.png" alt="Fraud Monitor Dashboard — Live Feed View" width="100%" />
</p>

> *Dashboard previews above render the exact `app/static/` interface using scored output from the bundled synthetic stream generator (`app/events.py`) and `Demo MLlib LR v1` scoring thresholds.*

### Risk Tiers and Suggested Analyst Actions

| Model score | Dashboard priority | Suggested analyst action |
| --- | --- | --- |
| Below `0.50` | **Routine** | Continue monitoring |
| `0.50` to below `0.90` | **Review** | Inspect transaction context |
| `0.90` and above | **Urgent** | Verify with the cardholder |

These illustrative thresholds apply to the positive-class probability score. The dashboard displays model provenance, counts in the selected window, and the highest-scoring alerts. It indicates **Stream delayed** after 20 seconds without new input and reports **Disconnected** database failures separately while keeping the last snapshot time visible.

---

## Run on Windows 11

### 1. Prepare Docker

Install [Docker Desktop for Windows](https://docs.docker.com/desktop/setup/install/windows-install/) using its [WSL 2 backend](https://docs.docker.com/desktop/features/wsl/). Complete any WSL installation or restart requested by Docker, open Docker Desktop, and wait until the engine is running. Use **Linux containers**, not Windows containers.

Allow roughly **4 GB of available Docker memory** for this demo (more helps with the initial build). Internet access is required for container images, Python packages, and the Spark Kafka connector. Python, Java, Kafka, Spark, and MongoDB do **not** need separate installation on Windows.

Open **PowerShell** and verify:

```powershell
docker version
docker compose version
docker info --format '{{.OSType}}'
```

`docker version` must include a `Server` section, and the last command must print `linux`. If the engine is stopped, start Docker Desktop before continuing.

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

The first build can take several minutes depending on your connection and machine. `kafka` and `mongo` should become healthy; `producer`, `processor`, and `dashboard` should be running. `topic` is a one-time initializer and should show **Exited (0)**.

### 4. Open the real-time dashboard

Open **[http://localhost:8501](http://localhost:8501)** in your browser. Wait for the first scored batch while the processor trains its small demo model at startup. The header badge should turn **● Live**, and the feed and counts will update automatically without reloading. Switch between **Priority queue** and **Live feed**, and test the 5-, 10-, and 30-minute rolling windows.

Only port `8501` is published, bound strictly to `127.0.0.1` on your local machine. All other services communicate over Docker's internal network.

### 5. Run the code demonstration and smoke test

Run these from the project folder in a second PowerShell window if needed:

```powershell
# Publish two traceable cases and show their Kafka offsets and stored model scores.
docker compose exec -T producer python demo.py

# Also test duplicate handling, malformed-record quarantine and the dashboard API.
docker compose exec -T producer python demo.py --smoke
```

Both commands should end with `Dashboard snapshot:` and exit with status `0`. With the default model, the typical case must score **Routine** and the unusual case **Urgent**. The smoke test exits with an error if any assertion fails (waiting up to 3 minutes per processing check).

### 6. Stop or restart

```powershell
docker compose down
# Start again later; existing Kafka, MongoDB and checkpoint volumes are retained.
docker compose up -d
```

To intentionally erase all demo history and checkpoints for a clean restart, run `docker compose down --volumes`, then start again. This removes this Compose project's named volumes and is not required for an ordinary stop.

---

## Quick Start on Linux or macOS

Install Docker with Compose and start its Linux container engine (allocate ~4 GB RAM). The first build requires internet access for base images, Python packages, and Spark's Kafka connector.

```sh
docker compose up --build -d
```

Open **[http://localhost:8501](http://localhost:8501)**. The dashboard initially shows *Awaiting events* while Spark fits the demo model and catches up with Kafka. The simulator publishes roughly two transactions per second.

```sh
docker compose exec producer python demo.py
```

## Two-Minute Live Presentation Walkthrough

1. Open **Live feed** and watch the transaction count and per-minute bars update live. The orange segment inside each bar counts flagged alerts within total volume (including the current partial minute).
2. Show the `publish` call in [producer.py](app/producer.py) and `readStream`, `score`, and `foreachBatch` in [stream.py](app/stream.py). Run `docker compose exec producer python demo.py` — it emits a typical **€34.50** transaction and an unusual **€825.00** transaction with unique IDs, then prints the acknowledged Kafka partition/offset, stored MongoDB scores, and live dashboard snapshot.
3. Switch to **Priority queue**. With the bundled model, the unusual demo case appears as **Urgent** with the recommended action *Verify with the cardholder*, while **Review**-tier alerts suggest *Inspect transaction context*. These are analyst recommendations; the demo does not automatically place holds, contact customers, or log completed investigations.
4. Highlight **Flagged amount** and **Fraud alerts (%)** to discuss financial exposure selected for review versus analyst workload. Flagged value measures review exposure; confirmed fraud, prevented loss, precision, and recall require ground-truth outcome labels.

---

## Phase 1 Offline Study and Benchmarks

To reproduce the study, open the notebook in a fresh Colab runtime with a GPU if available. Run the environment cell, restart the runtime if it requests that, then run the notebook in order. Leave `BD_QUICK` unset for the full experiment. The notebook verifies the source CSV checksum, generates the large dataset locally and exports `BigData_Phase1_Revised_Deliverables.zip` with measurements and figures. Keep the executed notebook and any required dataset separately. The report template has blank student and ID fields in `REPORT_META`. Fill these in for a named course submission. Running the dashboard does not require rerunning the notebook.

The completed [Phase 1 notebook](BigData_Phase1_Fraud_Detection_Improved.ipynb) documents two explicitly separated studies:

- **Study A (Real Banking Data):** Three classifiers evaluated on a leak-free, feature-group-stratified holdout of the **Worldline/ULB European cardholder dataset** (284,807 raw transactions; 492 frauds, 0.172%; 227,014 train / 56,712 test after deduplication with zero shared feature groups).
- **Study B (Big Data Spark Scale):** Three PySpark MLlib classifiers trained and evaluated on a **3.02 GiB uncompressed CSV** synthetic dataset (**8,100,000 rows**; 6,479,078 train / 1,620,922 test; compressed Parquet 1.96 GB) generated by a class-conditional Gaussian mixture fit on real training rows only.

This repository does not redistribute the original transaction CSV. The Phase 2 live simulator sends `Time`, `Amount` (EUR), anonymised PCA components `V1`–`V28`, a unique `transaction_id`, and `source`. Spark computes the 33 Phase 1 features in the same order (`V1`–`V28`, `Amount`, `relative_hour`, `relative_hour_sin`, `relative_hour_cos`, `Amount_log`). By default, Spark MLlib fits a small seeded logistic regression (`Demo MLlib LR v1`, 1,200 rows) at startup. Labels never enter Kafka or scoring inputs.

The source contains 1,081 duplicate rows and no missing values. After removing exact duplicates, 2,804 rows repeat an engineered feature vector. Grouping identical vectors before splitting keeps these repeats together. Both splits span nearly the same two days. The test measures performance on held-out transactions from that period and cannot establish future performance or independence by cardholder.

### Exploratory Data Analysis (Real Training Partition)

<p align="center">
  <img src="docs/images/phase1-eda-overview.png" alt="Phase 1 Real Training Data EDA — Class Imbalance, Log Amount, and Elapsed Time" width="100%" />
</p>

<details>
<summary>Explore the 28 anonymized features and the six that best separate the classes</summary>

Blue shows legitimate payments and orange shows fraud. The notebook clips the extreme tails for this display. The histograms compare the shapes of the distributions, so their heights do not show how often fraud occurs.

![Histograms of V1 through V28 for legitimate and fraudulent training payments](docs/images/phase1-eda-distributions.png)

<p align="center">
  <img src="docs/images/phase1-eda-top-features.png" alt="Top 6 KS-Discriminating PCA Features: V14, V10, V12, V4, V11, V17" width="100%" />
</p>
<p align="center"><em>Top 6 features separating fraud from legitimate transactions by Kolmogorov–Smirnov statistic (V14 KS = 0.844, V10 = 0.803, V12 = 0.788, V4 = 0.767).</em></p>

</details>

<details>
<summary>Explore correlations and the fraud rate by elapsed hour</summary>

The heatmap includes the 28 anonymized features, the payment amount, the engineered features and the fraud label. Red indicates positive correlation and blue indicates negative correlation.

![Correlation heatmap for the real training data, including amount, log amount and relative time features](docs/images/phase1-eda-correlations.png)

The fraud rate peaks at relative hour 2 in this training sample. The dataset records elapsed seconds, so this peak cannot be assigned to a particular time of day.

![Fraud fraction over a relative 24-hour cycle, with the largest peak near 1.6 percent at relative hour 2](docs/images/phase1-eda-relative-hour.png)

</details>

<details>
<summary>Compare the synthetic Spark dataset with the real training data</summary>

<p align="center">
  <img src="docs/images/phase1-synthetic-eda.png" alt="Synthetic 8.1M-Row Dataset Diagnostics" width="100%" />
</p>
<p align="center"><em>Diagnostic comparison of the 8.1M-row generated Spark dataset against the real training distribution.</em></p>

</details>

### Study A — Real-Data Classifier Comparison (56,712 Holdout Rows, 95 Frauds)

| Model | Threshold | Precision | Recall | F1 | ROC-AUC | Average Precision | MCC | False Positives |
| --- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| Majority baseline | 0.500 | 0.0000 | 0.0000 | 0.0000 | 0.5000 | 0.0017 | 0.0000 | 0 |
| Logistic Regression | 0.500 | 0.8197 | 0.5263 | 0.6410 | 0.9610 | 0.6752 | 0.6564 | 11 |
| Random Forest | 0.500 | 0.8571 | 0.7579 | 0.8045 | 0.9521 | 0.7936 | 0.8057 | 12 |
| XGBoost (default) | 0.500 | 0.8085 | 0.8000 | 0.8042 | 0.9727 | **0.8090** | 0.8039 | 18 |
| **XGBoost (OOF-tuned)** | **0.730** | **0.9036** | **0.7895** | **0.8427** | **0.9727** | **0.8090** | **0.8444** | **8** |

At the training-OOF threshold (`0.72954`), XGBoost flags **€12,136.79** of holdout fraud exposure (vs. €4,437.79 missed) at just **1.41 false alerts per 10,000 legitimate transactions**.

<p align="center">
  <img src="docs/images/phase1-real-roc-pr.png" alt="Real Holdout ROC and Precision-Recall Curves" width="100%" />
</p>

<p align="center">
  <img src="docs/images/phase1-real-confusion-matrices.png" alt="Real Holdout Confusion Matrices — Logistic Regression, Random Forest, XGBoost" width="100%" />
</p>

### Study B — Full-Scale Spark MLlib (8.1M Rows / 3.02 GiB CSV)

Evaluated on the full **1,620,922-row** synthetic holdout (`2,672` synthetic frauds):

| Spark MLlib Model | Fit Time | Precision | Recall | F1 | ROC-AUC | Trapezoidal PR-AUC |
| --- | :---: | :---: | :---: | :---: | :---: | :---: |
| Spark Logistic Regression | 116.0 s | 0.9896 | 0.7856 | 0.8759 | 0.9505 | 0.8990 |
| **Spark Random Forest** | 478.3 s | **0.9976** | 0.9487 | **0.9726** | **0.9994** | **0.9890** |
| Spark Gradient-Boosted Trees | 688.8 s | 0.8858 | **0.9667** | 0.9245 | 0.9993 | 0.9824 |

*Synthetic-trained Spark models are also evaluated out-of-distribution on the protected real holdout in the notebook (where Spark Logistic Regression generalizes best with F1 = 0.6965, ROC-AUC = 0.9670).*

<p align="center">
  <img src="docs/images/phase1-spark-confusion-matrices.png" alt="Spark MLlib Confusion Matrices on 1.62M Synthetic Holdout Rows" width="100%" />
</p>

### Spark Optimization &amp; CPU vs. GPU Benchmarks

Controlled warm-runtime Spark experiments on the 8.1M-row dataset and verified CPU vs. CUDA (`Tesla T4`) benchmarks:

- **Broadcast vs. Sort-Merge Join:** **7.96 s** vs. **206.75 s** (~26× faster when broadcasting the lookup dimension table)
- **Shuffle Partitions:** `32` partitions (**5.41 s**) outperformed Spark's default `200` (**8.91 s**) on 2 local cores
- **Adaptive Query Execution (AQE):** Enabled (**7.12 s**) vs. disabled (**8.01 s**)
- **Input Partitions &amp; Caching:** `2` input partitions (**3.98 s**) matched available cores; uncached Parquet scans (**33.93 s**) beat forced `MEMORY_AND_DISK` (**66.32 s**) and `DISK_ONLY` (**88.27 s**) persistence on a 12.7 GiB single-node machine
- **GPU Acceleration (Tesla T4 CUDA vs. Xeon CPU):** **3.49× faster** XGBoost fit on 227,014 rows (`1.46 s` vs. `5.10 s`) and up to **25.8× faster** float32 matrix multiplication (`4096×4096`)

<p align="center">
  <img src="docs/images/phase1-spark-optimizations.png" alt="Apache Spark Optimization Benchmarks Across 5 Controlled Experiments" width="100%" />
</p>

<p align="center">
  <img src="docs/images/phase1-cpu-vs-gpu.png" alt="CPU vs Tesla T4 CUDA GPU Timing Comparison" width="100%" />
</p>

### Optimizing the live dashboard

The stream has two Kafka partitions and two local Spark execution threads. Each three-second trigger processes at most 500 offsets. Spark persists the parsed micro-batch for the valid and rejected branches, then releases it. The offline 32-partition result applies to a large batch aggregation. The live scoring path has no equivalent join or wide grouping.

MongoDB filters by indexed receipt time before building the chart and the two bounded lists. One per-minute aggregation supplies both chart totals and review counts. The API shares each window's encoded snapshot for up to 0.5 seconds across viewers. Each window has its own lock and failed reads are retried on the next request.

With the producer running, use `docker compose exec -T dashboard python benchmark.py` to compare ten concurrent reads of the 10-minute window. The benchmark includes MongoDB reads and JSON encoding, warms both paths, alternates order and reports five measured bursts per path. It excludes HTTP and browser rendering.

In a Windows 11 Docker Desktop run, sharing a snapshot cut the median time for ten simultaneous reads by **81%**. A single viewer polling every two seconds normally gets a fresh calculation.

![Median time for ten simultaneous reads of the same window. Independent reads took 13.79 ms, ranging from 13.74 to 17.48 ms. Shared snapshots took 2.57 ms, ranging from 2.51 to 2.68 ms.](docs/images/dashboard-read-times.svg)

**Stream latency** measures a different part of the pipeline. Across 100 stored transactions, the median time from Kafka receipt to Spark's `scored_at` timestamp was **2.74 s** and the 95th percentile was **4.23 s**. MongoDB write completion and the next browser refresh add time. These measurements describe the local demo workload.

### Model Explainability (SHAP — XGBoost on Real Holdout)

Across 1,500 randomly sampled test payments, **V14, V4 and V12** had the largest average influence on XGBoost scores. The notebook uses `TreeExplainer` to measure each feature’s contribution in log-odds, with a maximum additivity error of `8.58e-6`.

<table>
  <tr>
    <td width="50%" align="center">
      <img src="docs/images/phase1-shap-beeswarm.png" alt="XGBoost Global SHAP Summary Beeswarm" width="100%" /><br />
      <sub><strong>Global SHAP Summary</strong> (1,500 representative real-test rows, log-odds)</sub>
    </td>
    <td width="50%" align="center">
      <img src="docs/images/phase1-shap-importance.png" alt="Mean absolute SHAP values rank V14, V4 and V12 highest among individual features" width="100%" /><br />
      <sub><strong>Average influence</strong> across the same 1,500 payments</sub>
    </td>
  </tr>
</table>

<details>
<summary>See how V14, V4 and V12 affect the score</summary>

Each dot represents one payment. A contribution above zero pushes the score toward fraud. In this sample, low V14 and V12 values and high V4 values tend to raise the score.

![SHAP dependence plots for V14, V4 and V12 in the real test sample](docs/images/phase1-shap-dependence.png)

</details>

<details>
<summary>Compare all four outcomes near the review threshold</summary>

The notebook selected the payment closest to the **0.72954** review threshold in each outcome group. The two fraud cases scored **0.7367** and **0.7142**, placing them on opposite sides of the threshold. Red bars raise the model score and blue bars lower it.

| Actual outcome | Flagged for review | Below the review threshold |
| --- | --- | --- |
| Fraud | **Detected fraud · 0.7367** <br> ![SHAP contributions to a correctly flagged fraud](docs/images/phase1-shap-waterfall-tp.png) | **Missed fraud · 0.7142** <br> ![SHAP contributions to a fraud below the threshold](docs/images/phase1-shap-waterfall-fn.png) |
| Legitimate | **False alarm · 0.7839** <br> ![SHAP contributions to a legitimate payment flagged for review](docs/images/phase1-shap-waterfall-fp.png) | **Correctly unflagged · 0.7085** <br> ![SHAP contributions to a legitimate payment below the threshold](docs/images/phase1-shap-waterfall-tn.png) |

</details>

---

## Use a Fitted Phase 1 MLlib Model

After the notebook's Spark classification cell has run, execute the snippet below in the same Spark session to export the fitted assembler, scaler, and logistic regression together:

```python
from pyspark.ml import PipelineModel

PipelineModel(stages=[
    assembler, scale_model, spark_models["Spark Logistic Regression"]
]).write().save("phase1-lr")
```

Copy the exported directory to `models/phase1-lr` beside `compose.yaml`, add `PHASE1_MODEL=/models/phase1-lr` to a local `.env` file, and recreate the processor:

```sh
docker compose up -d processor
```

An invalid path fails startup explicitly. Existing scored documents keep their original `model` provenance field. Use a distinct directory name for each exported model.

---

## Storage and Recovery

- **Kafka broker:** Single-node KRaft broker (`apache/kafka:3.9.1`) with a two-partition `transactions` topic and 24-hour message retention (`LogAppendTime`). Spark consumes up to 500 offsets per micro-batch on a 3-second processing trigger; end-to-end latency includes micro-batch execution and the 2-second dashboard poll.
- **MongoDB idempotency &amp; quarantine:** Scored documents live in `fraud.events` keyed by `transaction_id`, using `$setOnInsert` upserts so duplicate deliveries or Spark checkpoint replays preserve the first scored offset. Malformed payloads are quarantined in `fraud.rejected` keyed by `topic-partition-offset`, and the dashboard quality counter filters `fraud.rejected` over the active rolling window.
- **Persistent volumes:** Named Docker volumes (`kafka-data`, `mongo-data`, `stream-state`) preserve broker logs, Spark checkpoints, and MongoDB history across `docker compose down` and restarts within Kafka's 24-hour retention window.

---

## Verification and Troubleshooting

```sh
docker compose config --quiet
docker compose ps -a
docker compose exec producer python demo.py --smoke
docker compose logs --tail=60 processor
docker compose down
```

The `--smoke` check publishes two traceable transactions, a duplicate of the first transaction, and a malformed event. It verifies first-offset preservation, expected risk priorities for the bundled model, malformed-event quarantine in `fraud.rejected`, consistent totals across all three dashboard windows and a fresh event arriving after the initial snapshot.

The [Streaming demo workflow](https://github.com/HassanG04/banking-fraud-stream/actions/workflows/stream-demo.yml) builds this Compose stack on a GitHub-hosted Linux runner and executes `demo.py --smoke` end to end. A green workflow run provides end-to-end verification for that commit; a queued or in-progress run is not yet a passing result.

| Symptom | What to check |
| --- | --- |
| `docker` is not recognized | Install Docker Desktop, then reopen PowerShell. |
| Cannot find `dockerDesktopLinuxEngine` or cannot connect to the daemon | Start Docker Desktop, wait for its Linux engine, then rerun `docker version`. |
| `no configuration file provided` | Change into the cloned/extracted folder containing `compose.yaml`. |
| Build fails downloading packages or resolving Maven dependencies | Restore internet access, inspect the download error, and rerun `docker compose up --build -d`. |
| Port `8501` is already in use | Stop the conflicting local service, or update the port mapping in `compose.yaml` to `127.0.0.1:8502:8501` and open `http://localhost:8502`. |
| Dashboard shows *Awaiting events* or *Stream delayed* | Run `docker compose ps -a` and `docker compose logs --tail=100 producer processor`. Initial Spark startup and model fitting take time. |
| Producer exited after a Kafka timeout | Once `docker compose ps -a` shows Kafka as healthy, run `docker compose start producer` and repeat `docker compose exec -T producer python demo.py --smoke`. |
| Dashboard shows *Disconnected* | Inspect `docker compose logs --tail=100 dashboard mongo`. |
| A container exits or is OOM-killed | Check container logs and Docker memory allocation (~4 GB recommended), then restart with `docker compose up -d`. |
| Kafka offsets unavailable after a long shutdown | Kafka retains data for 24 hours. Run `docker compose down --volumes` and `docker compose up -d` for a clean demo reset. |

---

The default model (`Demo MLlib LR v1`) demonstrates real-time scoring on simulated payments. Analysts decide how to respond to alerts. See the [Phase 1 notebook](BigData_Phase1_Fraud_Detection_Improved.ipynb) for performance on historical transactions.

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/images/aastmt-official.png" />
    <img src="docs/images/aastmt-emblem.png" height="84" alt="Arab Academy for Science, Technology and Maritime Transport" />
  </picture>
  <br />
  <strong>AASTMT · Big Data Analytics DS413</strong><br />
  Hassan Gebril and Youssef Ezzat
</p>
