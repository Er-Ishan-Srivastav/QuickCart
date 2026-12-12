# QuickCart — Team 5

Real-time grocery delivery platform for the C-DAC PGCP-BDA Real-Time Big Data Hackathon.

## Team and ownership

| Member | Role | Primary ownership |
|---|---|---|
| Ishan Srivastav | Team Lead / Platform & Order Orchestration | Architecture, integration contracts, Docker/platform, reference-data bootstrap, Redis operational state, store selection, atomic inventory reservation |
| Siddhi Sandip Patil | Data Engineer — Streaming | Python event producers, Kafka topics/partitioning, Spark Structured Streaming, event windows and streaming aggregates |
| Rutik Bhupal Dhere | Data Engineer — Batch | Dataset profiling, assortment-quality handling, Bronze/Silver/Gold ETL, Parquet and business analytics |
| Ankita Rajendra Hiwale | ML Engineer | Synthetic ETA labels, ETA model, four-hour store-SKU forecast, model evaluation and restock recommendations |
| Harshavardhan Tarachand Dhole (Harsh) | Full-stack Developer | FastAPI, WebSocket, customer app, store-operations dashboard and live UI integration |
| Kshitij Dhiraj Jaiswal | QA & Reliability Engineer | Functional/integration tests, concurrency and inventory tests, data reconciliation, load/latency testing, failure tests and submission verification |

## Project objective

Build a live QuickCart system that accepts grocery orders, selects the nearest store that can fulfil the entire basket, reserves inventory safely, predicts delivery time, assigns an available rider, tracks order progress, and produces a four-hour store-SKU demand forecast and restock list.

## Architecture requirements

The required pipeline is:

`Simulator → Kafka (3+ partitions) → Spark Structured Streaming → Redis + Parquet → AI → FastAPI/WebSocket → React frontend`

The batch path produces Bronze, Silver and Gold datasets. The live dashboard must be driven by current simulator and pipeline events, not static or prerecorded dashboard values.

## Repository layout

```text
.
├── api/                  # API request/response contracts
├── services/             # Order orchestration and operational services
├── simulator/            # Live order, inventory and rider event producers
├── streaming/             # Kafka consumers and Spark Structured Streaming
├── batch/                 # Bronze → Silver → Gold ETL
├── ml/                    # ETA and demand forecasting
├── frontend/              # Customer and store-operations UI
├── tests/                 # Functional, integration, load and resilience tests
├── infra/                 # Docker Compose and deployment configuration
├── data/
│   ├── source/            # Versioned compressed source dataset
│   ├── raw/               # Extracted source files (not committed)
│   ├── processed/         # Cleaned data (not committed)
│   └── lake/              # Bronze/Silver/Gold Parquet output (not committed)
├── artifacts/models/      # Small model artifacts required for the demo
└── docs/                  # Ownership, Git workflow and integration contracts
```

## First-time setup

1. Clone the repository.
2. Extract `data/source/dark_store_custom_dataset.zip` into `data/raw/`.
3. Copy `.env.example` to `.env` and set local values. Never commit `.env`.
4. Read `docs/GIT_WORKFLOW.md` and `docs/INTEGRATION_CONTRACTS.md` before coding.
5. Run only the bootstrap/health checks that the platform owner publishes. Application logic is being built during the hackathon.

Example extraction (PowerShell):

```powershell
Expand-Archive -Path .\data\source\dark_store_custom_dataset.zip -DestinationPath .\data\raw -Force
Copy-Item .env.example .env
```

Example extraction (Git Bash):

```bash
unzip -o data/source/dark_store_custom_dataset.zip -d data/raw
cp .env.example .env
```

## Integration rules

- `main` is the submission-ready branch. Do not push directly to `main`.
- `develop` is the shared integration branch.
- Each owner works on their own feature branch and opens a PR into `develop`.
- Ishan is the integration gatekeeper and merges after the owner and QA checks are complete.
- Shared contracts are changed only through a PR and must be communicated to all affected owners.
- Keep PRs small and merge working slices frequently.
- Do not commit extracted datasets, generated Parquet, `.env`, caches, or temporary load-test output.
- Do not commit secrets, passwords, API keys or personal credentials.

## Key documents

- [Ownership and work boundaries](docs/OWNERSHIP.md)
- [Git and collaboration workflow](docs/GIT_WORKFLOW.md)
- [Integration contracts](docs/INTEGRATION_CONTRACTS.md)
- [Dataset handoff and known caveats](docs/DATASET_HANDOFF.md)
- [Milestones and definition of done](docs/MILESTONES.md)

## Definition of done

A feature is done only when its owner can demonstrate it, its interface matches the agreed contract, relevant tests pass, and it is integrated into `develop`. A file existing in a branch is not proof that the feature works.
