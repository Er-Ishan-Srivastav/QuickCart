<div align="center">

# QuickCart Cloud

### Real-Time Quick-Commerce Operations, AI Forecasting & Autonomous Fulfillment OS

[![Live Demo](https://img.shields.io/badge/Live%20Demo-Vercel%20%2B%20Render-10b981?logo=vercel&logoColor=white)](https://frontend-nine-liart-70.vercel.app)
[![CI](https://github.com/Er-Ishan-Srivastav/QuickCart-Team5/actions/workflows/ci.yml/badge.svg)](https://github.com/Er-Ishan-Srivastav/QuickCart-Team5/actions/workflows/ci.yml)
[![Python 3.11](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.115-009688?logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com/)
[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-3.9%20KRaft-231F20?logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![PySpark](https://img.shields.io/badge/PySpark-3.5.3-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Redis](https://img.shields.io/badge/Redis-7.4%20Lua-DC382D?logo=redis&logoColor=white)](https://redis.io/)
[![React 18](https://img.shields.io/badge/React-18%20%2B%20Vite-61DAFB?logo=react&logoColor=black)](https://react.dev/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

**5,586 avg events/s x 11 min** · **200/200 Zero-Loss Broker Failover** · **12.5 ms WebSocket Push p95** · **13/13 Lakehouse DQ Checks**

[Architecture](docs/ARCHITECTURE_DIAGRAM.md) · [Presentation Deck](docs/QuickCart_Team5_Presentation.pptx) · [Verified Proofs](#verified-performance--reliability-scorecard) · [Quick Start](#quick-start-docker-compose)

</div>

---

## Overview

**QuickCart Cloud** is an end-to-end 7-layer real-time data engineering and full-stack operations platform built for 10-minute dark-store grocery delivery across 20 Navi Mumbai dark stores, 2,000 SKUs, and 24,000 active store-SKU inventory pairs.

Built during the **C-DAC PGCP-BDA 36-Hour Real-Time Big Data Hackathon (Team 5)**, it combines atomic whole-basket inventory control in Redis Lua, a 3-broker Kafka KRaft event backbone, PySpark Structured Streaming and Medallion Batch ETL, real-time ML inference, a Market-Basket recommendation engine, and a 6-workspace WebSocket-driven SaaS Operations Console.

---

## System Architecture

![QuickCart Cloud 7-Layer Architecture](docs/architecture_diagram.png)

> See [`docs/ARCHITECTURE_DIAGRAM.md`](docs/ARCHITECTURE_DIAGRAM.md) for the interactive Mermaid graph and layer-by-layer design tradeoffs.

---

## SaaS Operations Console Preview

| Executive Ops & QuickCart Data Plane | Workflow & Chaos Studio |
| :---: | :---: |
| ![Executive Ops & QuickCart Data Plane](docs/screenshots/01_executive_ops.png) | ![Workflow & Chaos Studio](docs/screenshots/02_chaos_studio.png) |

| Customer Storefront & FBT Recommendations | Orders Queue & Live MMR Fleet Map |
| :---: | :---: |
| ![Customer Storefront & FBT Recommendations](docs/screenshots/03_storefront_fbt.png) | ![Orders Queue & Live MMR Fleet Map](docs/screenshots/04_orders_radar.png) |

---

## Key Capabilities

| Workspace / Subsystem | Engineering Highlights |
| :--- | :--- |
| **Atomic Order & Inventory Core** | Haversine nearest eligible dark-store routing + Redis Lua scripts (`RESERVE_LUA`, `TRANSITION_LUA`) enforcing whole-basket atomicity (`0 <= reserved <= on_hand`) and transactional outbox publishing (`qc:outbox`). |
| **3-Broker Kafka KRaft Mesh** | Apache Kafka 3.9.2 (`RF=3`, `min.insync.replicas=2`) across 5 canonical topics (`order_event`, `inventory_event`, `rider_location`, `order_status`, `quickcart_alerts`, 45 total partitions) with idempotent `acks=all` delivery. |
| **PySpark 3.5.3 Streaming & Medallion Lake** | Real-time Bronze Parquet ingestion (`1.55M+` events) + cached 5-minute event-time watermark aggregations into Redis; Silver (`34.56M` hourly / `1.44M` daily) and Gold Parquet analytics tables. |
| **Pipeline-Native AI & Honest Governance** | Inline + multi-replica vectorized `HistGradientBoostingRegressor` ETA scoring (`< 200 ms` p95). Demand forecasting explicitly selects the validated `recent4h_baseline` (`MAE 0.259` vs ML `0.306`) with per-SKU coverage gating and `automated_restock_allowed: false`. |
| **Frequently Bought Together (Stretch Goal)** | Market-basket association rules mined from `historical_order_items.csv.gz` + live Redis co-purchase updates (`ml/build_basket_recommendations.py`), serving sub-10ms lift-ranked recommendations at `/api/v1/recommendations/basket`. |
| **Flagship 6-Workspace SaaS Console** | React 18 + Vite UI over non-blocking WebSocket push (`/ws/v1/quickcart`) featuring an animated SVG topology canvas, interactive MMR radar map with live weather overlay, **Workflow & Chaos Studio** (5-workflow sequence + **7 PM Heavy Rain Demo Story**), Restock Inspector drawer, and Customer Storefront. |

---

## Verified Performance & Reliability Scorecard

Every target below was measured live against the Docker Compose stack and committed as verifiable JSON artifacts:

| Target | Requirement | Verified Result | Evidence |
| :--- | :--- | :--- | :--- |
| **Sustained Throughput** | 5,000 events/s x 10 min | **5,586.11 avg eps** (`3,697,526` events in `661.91s`, peak `6,241.9` eps, `0` failures) | [`artifacts/scale_benchmark_proof.json`](artifacts/scale_benchmark_proof.json) |
| **Live Broker-Kill Failover** | Zero data loss on broker kill | **200 / 200 probes verified** from surviving brokers while `kafka2` was stopped (`zero_data_loss: true`) | [`artifacts/failover_proof.json`](artifacts/failover_proof.json) |
| **End-to-End Push Latency** | `< 3,000 ms` p95 | **12.5 ms steady-state p95** over `/ws/v1/quickcart` | `api/main.py` |
| **AI ETA Scoring Latency** | `< 500 ms` p95 | **14.4 – 200 ms p95** (inline + vectorized streaming replicas) | `services/eta.py`, `services/ai_stream_scorer.py` |
| **Lakehouse & Redis DQ** | Bronze -> Silver -> Gold + invariants | **13 / 13 checks passed** (`1.55M+` Bronze, `34.56M` Silver, `24K` Gold profiles, `0` stock violations, `0` DLQ) | [`artifacts/live_dq_report.json`](artifacts/live_dq_report.json) |
| **Automated Test Suite** | Passing unit tests | **17 / 17 `pytest` passed** (GitHub Actions CI + Docker) | `tests/` |

> **Scientific Honesty & Model Limitations:**
> - **ETA Model (`MAE 0.96 min`, `R² 0.95`):** Evaluated on synthetic simulator labels, not observed real-world GPS delivery times.
> - **Demand Forecasting:** Observed sales are stockout-censored; the pipeline intentionally retains `recent4h_baseline` (`ML blend = 0%`) until a model beats it on rolling time-forward validation.

---

## Production Bottlenecks Diagnosed & Solved

| Bottleneck Observed Under Load | Root Cause | Engineering Fix | Measured Impact |
| :--- | :--- | :--- | :--- |
| **WebSocket E2E p95 spiked to `3,841 ms`** | Unconditional `asyncio.sleep(0.05)` inside `/ws/v1/quickcart` capped Redis Pub/Sub draining at 20 msg/s | Moved `sleep` to the idle-only branch (`api/main.py`) so queued events drain immediately | E2E p95 dropped to **`12.5 ms`** steady-state |
| **Dashboard API stalled during 5K EPS bursts** | `/api/v1/riders`, `/ops/overview`, and `/products` ran `scan_iter` across 100K+ `qc:processed:*` dedupe keys | Replaced full-keyspace scans with O(1) index pipelines (`qc:riders:geo`, `qc:assortment:{sid}`) + TTL caches | Sub-50 ms API responses even at `5,586 eps` |
| **Streaming AI p95 hit `1,956 ms` + `51K` lag** | `scikit-learn` `HistGradientBoostingRegressor` spawned OpenMP threads across all cores inside every replica | Pinned `OMP_NUM_THREADS=1` / `OPENBLAS_NUM_THREADS=1` and scaled `ai-scorer` across 12 partitions | AI p95 dropped to **`14.4 – 25.8 ms`** (`< 500 ms` SLA) |
| **PySpark microbatch lag under burst traffic** | `write_microbatch` invoked 6 separate Spark actions (`.count()`, `.agg()`, 4 `.collect()`s) without caching | Wrapped microbatches in `batch_df.persist()` / `unpersist()` and tuned shuffle partitions (`streaming/quickcart_aggregations.py`) | Eliminated 6× Kafka re-reads per microbatch |

---

> **Live Interactive Demo:** [https://frontend-nine-liart-70.vercel.app](https://frontend-nine-liart-70.vercel.app) *(hosted on Vercel + Render Free in `CLOUD_DEMO_MODE` — allows live order placement, Redis Lua stockouts, 7 PM Rain Chaos Studio, Leaflet Fleet Map & FBT cart recommendations; allow ~30–50s on first load if the free Render container is waking from idle).*

## Quick Start (Docker Compose)

```bash
# 1. Clone and configure environment
git clone https://github.com/Er-Ishan-Srivastav/QuickCart-Team5.git
cd QuickCart-Team5
cp .env.example .env

# 2. Boot Redis, 3 Kafka KRaft brokers, FastAPI, Outbox, Operational Consumer & AI Scorers
docker compose --env-file .env -f infra/docker-compose.yml up -d --build --scale ai-scorer=4

# 3. Bootstrap 20 dark stores, 2,000 SKUs, and 24,000 opening inventory pairs (first run)
docker compose --env-file .env -f infra/docker-compose.yml --profile init run --rm bootstrap

# 4. Start PySpark streaming, React SaaS Console, and live event simulator
docker compose --env-file .env -f infra/docker-compose.yml   --profile streaming --profile ui --profile demo up -d --build
```

- **SaaS Operations Console:** `http://localhost:5173`
- **FastAPI OpenAPI Docs:** `http://localhost:8000/docs`

### Run Verification & Demo Scripts

```bash
# Run full unit test suite (17 tests)
docker compose --env-file .env -f infra/docker-compose.yml exec -T api pytest -v tests/

# Run live Lakehouse + Redis Data Quality verification (13 checks)
docker compose --env-file .env -f infra/docker-compose.yml exec -T api python -m scripts.run_dq_checks

# Build Frequently Bought Together association rules from order history
docker compose --env-file .env -f infra/docker-compose.yml exec -T api python -m ml.build_basket_recommendations

# Reproduce live Kafka broker-kill zero-data-loss failover (~20 seconds)
(sleep 4 && docker stop infra-kafka2-1) &
docker compose --env-file .env -f infra/docker-compose.yml exec -T api python -m scripts.test_broker_failover
docker start infra-kafka2-1
```

---

## Project Structure

```text
QuickCart-Team5/
├── api/                    # FastAPI control plane, WebSocket push, FBT & Ops APIs
├── services/               # Redis Lua inventory, OrderService, Outbox, Consumers, AI Scorer, Chaos Studio
├── streaming/              # PySpark 3.5.3 Bronze ingestion & 5-minute Redis aggregations
├── batch/                  # PySpark Silver/Gold Medallion ETL pipelines
├── ml/                     # ETA training, Demand forecasting, Forecast writer & FBT rule mining
├── simulator/              # Live customer basket, GPS rider & restock stream generator
├── frontend/               # React 18 + Vite 6-workspace SaaS Console
├── scripts/                # Topic init, 5k+ EPS benchmark, Broker failover proof, DQ checks, PPTX generator
├── infra/                  # Docker Compose (3 Kafka KRaft brokers, Redis, API, Spark, UI) & Dockerfiles
├── artifacts/              # Trained models & verified JSON scale/failover/DQ proof artifacts
├── docs/                   # Architecture diagrams (PNG + Mermaid), 9-slide PPTX deck & technical notes
└── tests/                  # Pytest unit & contract test suite
```

---

## Deliverables & Documentation

- **Architecture Diagram:** [`docs/ARCHITECTURE_DIAGRAM.md`](docs/ARCHITECTURE_DIAGRAM.md) · [`docs/architecture_diagram.png`](docs/architecture_diagram.png)
- **Executive Presentation Deck (9 Slides):** [`docs/QuickCart_Team5_Presentation.pptx`](docs/QuickCart_Team5_Presentation.pptx)
- **Detailed Implementation & Verification Report:** [`QUICKCART_PROJECT_STATUS.md`](QUICKCART_PROJECT_STATUS.md)

## Team 5

Built by **Ishan Srivastav** (Team Lead · Platform & Analytics), **Ankita Rajendra Hiwale** (ML), **Harshavardhan Tarachand Dhole** (Full-Stack), **Kshitij Dhiraj Jaiswal** (QA & Reliability), **Rutik Bhupal Dhere** (Batch ETL), and **Siddhi Sandip Patil** (Streaming).
