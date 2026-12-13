# QuickCart Team 5 — Parallel Independent Build Playbook

**C-DAC PGCP-BDA | Real-Time Big Data Hackathon | Team 5**  
**Purpose:** Let each member build and verify their own module independently before Ishan begins platform integration.

---

## 1. The working model has changed

The team has limited experience with shared Git projects. Therefore, the first development phase will be deliberately isolated:

1. Five members independently build their assigned modules in their own feature branches.
2. Each module must run locally using its own inputs, fixtures, mock adapters and instructions.
3. A member must not need another member's code, branch, running service or unfinished work to complete their first deliverable.
4. Every member pushes their completed work to their own GitHub feature branch.
5. Ishan starts the platform/order-orchestration implementation only after all five branches have been pushed and their handoff checklists are complete.
6. Ishan then reviews the outputs, reconciles interfaces, integrates the modules into `develop`, and creates the final end-to-end system.

**What “independent” means:** You may use the supplied dataset and read `docs/INTEGRATION_CONTRACTS.md`, but your code must not import another member's module or require another member's process to be running. Use local fixtures or a local mock adapter where a future service is not yet available.

**Important:** Mock data is for independent development and testing only. The final hackathon demonstration must use the live simulator and actual processing pipeline, not a hard-coded or prerecorded dashboard.

## 2. Team ownership and branch map

| Member | Role in the independent phase | Owned folders | Feature branch |
|---|---|---|---|
| Siddhi Sandip Patil | Streaming Data Engineer | `simulator/`, `streaming/` | `feature/siddhi-streaming` |
| Rutik Bhupal Dhere | Batch Data Engineer | `batch/` | `feature/rutik-batch-etl` |
| Ankita Rajendra Hiwale | ML Engineer | `ml/` | `feature/ankita-ml` |
| Harshavardhan Tarachand Dhole | Full-stack Developer | `frontend/` | `feature/harsh-fullstack` |
| Kshitij Dhiraj Jaiswal | QA & Reliability Engineer | `tests/` | `feature/kshitij-qa` |
| Ishan Srivastav | Team Lead / Platform & Order Orchestration | `services/`, `infra/`, platform bootstrap and integration | `feature/ishan-platform-order` (held until the five handoffs arrive) |

### Folder boundaries

- Siddhi may work only in `simulator/` and `streaming/`.
- Rutik may work only in `batch/`.
- Ankita may work only in `ml/`.
- Harsh may work only in `frontend/`.
- Kshitij may work only in `tests/`.
- Ishan reserves `services/` and `infra/` for the integration phase.
- Do not edit root `README.md`, `.gitignore`, `.env.example`, shared `api/` contracts, `docs/INTEGRATION_CONTRACTS.md`, or the root dependency files during the independent phase. Tell Ishan about any proposed shared change; record it in your own module README instead.

A module may add its own `README.md`, dependency file, local configuration, tests, and development-only Compose file inside its owned folder.

## 3. Common project rules and interface contracts

Read `docs/INTEGRATION_CONTRACTS.md` before building. Do not wait for another person to implement the contract. Use its documented shape and create your own sample fixtures.

### 3.1 Common event envelope

Every event produced by the simulator must follow this general structure:

```json
{
  "event_id": "unique-event-id",
  "event_type": "order_placed",
  "schema_version": 1,
  "event_time": "2026-12-12T12:30:00Z",
  "producer": "quickcart-simulator",
  "entity_id": "ORD-10001",
  "payload": {}
}
```

Rules:

- `event_id` must be unique and stable for deduplication.
- `event_time` must be ISO-8601 UTC.
- Keep event time separate from processing/ingestion time.
- Use numeric values for quantity, price, coordinates and durations.
- Do not use text such as `"NA"` for missing values; use `null` or omit the field consistently.

### 3.2 Required source topics

| Topic | Partition key | Meaning |
|---|---|---|
| `order_event` | `order_id` | Order placed/cancelled and source order updates |
| `inventory_event` | `store_id:sku_id` | Sale, restock, damage, return or adjustment |
| `rider_location` | `rider_id` | Rider location and availability |

Siddhi must create at least three partitions per required input topic. The local single-broker development setup is only for independent functional testing; it does not prove broker-failure resilience.

### 3.3 Shared source dataset

The source archive is already in the repository:

`data/source/dark_store_custom_dataset.zip`

Extract it locally to `data/raw/`. Do not commit extracted CSVs or generated outputs.

Expected files include 20 stores, 2,000 SKUs, 12,000 store-SKU capacity rows, 15,000 orders, 30,892 order lines, a 2.4-million-row daily demand table, 60 weather rows and 60 festival-calendar rows.

Known limitations that all relevant modules must preserve:

- Many historical order lines do not match the declared store-SKU assortment. Flag these; do not quietly treat them as valid live assortment.
- Source order timestamps are at midnight. They are not genuine time-of-day labels.
- The data does not include real inventory movement, customer-location history, rider GPS history or actual delivery-completion labels.
- Store coordinates are illustrative. Do not describe them as verified store premises.
- Some product/category/subcategory mappings are inconsistent.

## 4. Git for first-time team-project contributors

Use **Git Bash** on Windows. Do not use GitHub's upload-files button for code. The intended path is clone → edit your own branch → commit → push.

### 4.1 One-time setup on each person's computer

Install Git for Windows. Open Git Bash and configure your identity once:

```bash
git config --global user.name "Your Full Name"
git config --global user.email "your-github-email@example.com"
```

Use the email associated with your GitHub account, or your GitHub noreply address.

### 4.2 Clone the shared repository

Replace `<OWNER>` with the GitHub username or organisation that owns `QuickCart-Team5`:

```bash
git clone https://github.com/<OWNER>/QuickCart-Team5.git
cd QuickCart-Team5
git fetch origin
git branch -a
```

`git branch -a` lists the local and remote branches. Find your assigned `origin/feature/...` branch.

### 4.3 Check out only your assigned branch

Run exactly one command from the table:

| Member | Command |
|---|---|
| Siddhi | `git switch --track origin/feature/siddhi-streaming` |
| Rutik | `git switch --track origin/feature/rutik-batch-etl` |
| Ankita | `git switch --track origin/feature/ankita-ml` |
| Harsh | `git switch --track origin/feature/harsh-fullstack` |
| Kshitij | `git switch --track origin/feature/kshitij-qa` |

Confirm the branch before editing:

```bash
git status --short --branch
```

The branch name must be your own `feature/...` branch. If the branch is missing, stop and tell Ishan. Do not start work on `main` or `develop`.

### 4.4 The five Git commands you will use most

```bash
git status                 # See changed files and current branch
git add <your-folder>      # Stage only files you own
git commit -m "message"    # Save a checkpoint locally
git push -u origin HEAD    # Upload your branch (first push)
git push                   # Upload later commits
```

Example for Siddhi:

```bash
git add simulator streaming
git commit -m "feat(streaming): add independent streaming module"
git push -u origin HEAD
```

After the first successful push, use `git add`, `git commit`, and `git push` for each new checkpoint.

### 4.5 What Git terms mean

- **Repository:** The shared project folder and its saved history.
- **Branch:** Your separate line of work. Your branch is your workspace on GitHub.
- **Commit:** A named checkpoint of changes on your computer.
- **Push:** Upload your commits to GitHub.
- **Pull request (PR):** A request to review and merge a branch into another branch. During this isolated phase, push your branch and notify Ishan; do not merge it yourself.
- **Merge:** Combine a completed branch into the integration branch. Ishan handles this after all five handoffs.

### 4.6 Beginner safety rules

- Never work directly on `main` or `develop`.
- Do not use `git reset --hard`, `git clean -fd`, `git push --force`, or `git push -f`.
- Do not run commands copied from the internet that delete or overwrite files unless you understand them.
- Do not commit `.env`, passwords, API keys, virtual environments, `node_modules`, generated Parquet, extracted source CSVs, logs or large generated datasets.
- Do not edit another member's folders.
- If Git reports a conflict, rejected push, detached HEAD or an unfamiliar error, stop. Copy the full terminal output and send it to Ishan. Do not attempt random recovery commands.

### 4.7 How to finish your independent branch

Before saying “done”, make sure:

1. Your module has a README with setup and run commands.
2. A new user can run it using only the supplied repository and your instructions.
3. Your module has tests or a repeatable validation command.
4. The module produces a sample output or report.
5. All changes are inside your owned folder.
6. Your latest commit has been pushed.

Send Ishan: your branch name, latest commit hash (`git log -1 --oneline`), run command, test command, output location and known limitations.

### 4.8 Your first small commit (recommended practice)

Before writing application code, create a short `README.md` inside your own module folder using VS Code. Include your name, module purpose and the commands you expect to document. Then run:

```bash
git status --short --branch
git add <your-owned-folder>
git commit -m "docs(scope): add module README"
git push -u origin HEAD
```

Open your feature branch on GitHub and confirm the commit and README are visible. This confirms your account can push before you begin the larger task. If the push fails, send Ishan the full error; do not switch branches or force-push.

---

# 5. Siddhi — Streaming Data Engineer

**Branch:** `feature/siddhi-streaming`  
**Owned folders:** `simulator/` and `streaming/`  
**Goal:** Independently build a working event-generation and stream-processing system. It must run without Ishan's order service, Rutik's ETL, Ankita's model, Harsh's frontend or Kshitij's tests.

## 5.1 Your standalone architecture

```text
Reference CSVs (read-only)
          |
          v
Python simulator
  | order_event
  | inventory_event
  | rider_location
          |
          v
Local Kafka broker
  | three topics; >= 3 partitions each
          |
          v
Spark Structured Streaming
  | parse and validate envelope
  | event-time handling / deduplication
  | five-minute window aggregations
          |
          v
Local development sinks
  | processed JSON samples
  | Parquet streaming output
  | console metrics / counts
```

**Independence rule:** For your first deliverable, write processed results to local files/console. Do not require Ishan's Redis service. Define a small sink interface so Ishan can later attach a Redis adapter without rewriting your Spark transformations.

## 5.2 Work inside these paths

```text
simulator/
  README.md
  requirements.txt
  config/
  src/quickcart_simulator/
  sample_events/

streaming/
  README.md
  requirements.txt
  dev/docker-compose.yml
  src/quickcart_streaming/
  jobs/
  tests/
  output/                 # generated; do not commit
```

Do not create or edit a root-level Docker Compose file. Your local Kafka Compose file must live inside `streaming/dev/` and be used only for your independent test environment.

## 5.3 Complete build steps

1. Extract the supplied dataset into `data/raw/` using the repository instructions. Read store and SKU IDs; do not change the source CSVs.
2. From the repository root, create and activate your local environment: `python -m venv .venv`, then `source .venv/Scripts/activate` in Git Bash (PowerShell: `.\.venv\Scripts\Activate.ps1`).
3. Create `simulator/requirements.txt` with the producer, Kafka-client and validation dependencies. Install them with `python -m pip install -r simulator/requirements.txt`.
4. Create `simulator/pyproject.toml` so your `simulator/src/quickcart_simulator/` package can be installed locally. Run `python -m pip install -e ./simulator` from the repository root.
5. Create `streaming/dev/docker-compose.yml` to start a local Kafka development broker and, optionally, Kafka UI. Document the image/version used. A single broker is fine for local functional work; it does not prove broker resilience.
6. Create `streaming/requirements.txt` for PySpark and your streaming utilities. Install it in the same local environment. Document the Spark/Kafka connector combination used by your chosen Spark version.
7. Create the three input topics: `order_event`, `inventory_event`, and `rider_location`. Each topic must have at least three partitions. Use the agreed event key consistently.
8. Implement event builders that produce the common envelope. Generate realistic but bounded values: valid store/SKU IDs, positive order quantities, valid coordinates and controlled rider statuses.
9. Implement three producer entry points or one configurable producer with three event modes. Add a controllable event rate and a fixed random seed option.
10. Save representative messages in `simulator/sample_events/`. These are schema examples, not prerecorded live-demo data.
11. Implement the Spark job to read Kafka JSON, validate/parse the envelope, route malformed records to a separate output, use `event_time`, deduplicate by `event_id`, and calculate five-minute store/order/SKU/rider metrics.
12. Write processed results to local Parquet and a concise console summary. Make output paths configurable and default them to ignored local output folders.
13. Add unit tests for event construction/schema validation and a smoke test that starts the producer and confirms Spark receives records.
14. Write `simulator/README.md` and `streaming/README.md` with exact start/stop commands, topic list, partition count, sample payloads and known limitations.

## 5.4 Minimum event content

- `order_event`: order ID, customer ID, customer coordinates, items (SKU and quantity), cart value, requested time.
- `inventory_event`: store ID, SKU ID, quantity delta, reason and optional order ID.
- `rider_location`: rider ID, latitude, longitude, speed, availability/status.

Use the exact common envelope in `docs/INTEGRATION_CONTRACTS.md`. Do not add private field names that contradict the shared contract. Additional fields are allowed only if documented and optional.

## 5.5 Commands and proof

Your README must give copyable commands equivalent to:

```bash
# From repository root
python -m venv .venv
source .venv/Scripts/activate
python -m pip install -r simulator/requirements.txt
python -m pip install -e ./simulator
python -m pip install -r streaming/requirements.txt

# Start your local Kafka environment
cd streaming/dev
docker compose up -d
cd ../..

# Run simulator and Spark job using the exact entry points you implement
python -m quickcart_simulator.run --events-per-second 10 --duration-seconds 60
# spark-submit <your documented streaming job and arguments>

# Stop the local broker when finished
cd streaming/dev
docker compose down
```

The example entry point is a proposed name; make the actual module and Spark command match your implementation and README.

**Acceptance criteria:** all three topics receive valid events; each has at least three partitions; Spark consumes them; malformed records are counted separately; duplicate IDs are handled; five-minute aggregates are produced; local Parquet output is readable; a teammate can reproduce the run from your README.

**Handoff to Ishan:** topic names and keys, event schema samples, producer rate controls, Spark output schema, checkpoint location behaviour, sample run output and the exact start command.

---

# 6. Rutik — Batch Data Engineer

**Branch:** `feature/rutik-batch-etl`  
**Owned folder:** `batch/`  
**Goal:** Build a complete standalone historical-data quality and Bronze/Silver/Gold pipeline without needing Siddhi's Kafka data or anyone else's code.

## 6.1 Your standalone architecture

```text
data/source/dark_store_custom_dataset.zip
                 |
                 v
        Extracted source CSVs
              data/raw/
                 |
                 v
             Bronze
      Preserve source + load metadata
                 |
                 v
              Silver
  Type fixes / validation / exceptions
                 |
                 v
               Gold
  Store / SKU / daily business aggregates
                 |
                 v
       Local Parquet + quality report
```

For hourly-order, stock-out and SLA outputs that the daily source cannot genuinely support, create a clearly labelled synthetic fixture set inside your own module. This makes your transformations testable without depending on Siddhi. Do not label synthetic fixture results as observed history.

## 6.2 Work inside these paths

```text
batch/
  README.md
  requirements.txt
  config/
  src/quickcart_batch/
  schemas/
  fixtures/                 # small synthetic event fixtures only
  tests/
  reports/                 # generated reports; commit only compact reports
```

Write generated Parquet under `data/lake/` or another documented ignored output path. Do not commit generated lake files.

## 6.3 Complete build steps

1. Extract the supplied source ZIP to `data/raw/`. Verify the eight CSVs and data dictionary are present.
2. From the repository root, create/activate `.venv` (`python -m venv .venv`; Git Bash: `source .venv/Scripts/activate`) and install `batch/requirements.txt`.
3. Create `batch/pyproject.toml` and install the module with `python -m pip install -e ./batch`, so the documented package command works from the repository root.
4. Use PySpark for the batch implementation; keep any lightweight profiling helper separate.
5. Build a configurable input-path layer so your job does not depend on a particular machine's absolute path.
6. Read the source CSVs with explicit schemas where practical. Record row counts and source filenames in a validation report.
7. Create Bronze outputs that preserve source records and source provenance. Do not silently drop rows during Bronze ingestion.
8. Create Silver outputs with typed dates/numbers, trimmed identifiers, null handling, duplicate checks, valid foreign-key checks and explicit exception outputs.
9. Validate the known store-SKU issue: the source declares 600 active SKUs per store, but historical transactions include pairs outside that declared assortment. Keep an exception table or flag; do not silently convert those pairs into valid assortment.
10. Validate order headers against order items: unique order IDs, valid references, item counts and order-value reconciliation.
11. Reconcile `daily_store_sku_demand.csv` to non-zero item aggregates for matching date/store/SKU keys. Save reconciliation counts and mismatches.
12. Produce history-backed Gold tables such as daily units/revenue by store, daily demand by store-SKU, store performance and SKU performance.
13. The official QuickCart requirement asks for orders and revenue by store and hour, stock-out rate and SLA adherence. The supplied source has midnight timestamps and no true stock-out or delivery-completion history. Create small synthetic event fixtures with event times and status/inventory changes, then implement a separate transformation path for the required hourly/stock-out/SLA schemas. Clearly mark this fixture path as synthetic and replace its input with real simulator output during final integration.
14. Partition Parquet outputs sensibly (for example by event date or business date). Avoid generating thousands of tiny files.
15. Add a single run command and tests for schema, row counts, reconciliation and exception handling.
16. Document every Gold table: name, columns, data types, grain, source, refresh mode and whether its labels are historical or synthetic.

## 6.4 Required handoff schemas

At minimum, document these output datasets:

| Gold output | Grain | Required fields (minimum) |
|---|---|---|
| `orders_by_store_hour` | store + hour | business_date, hour, store_id, orders_count |
| `revenue_by_store_hour` | store + hour | business_date, hour, store_id, revenue |
| `stockout_rate_by_store_day` | store + day | business_date, store_id, sku_count, stockout_sku_count, stockout_rate |
| `sla_adherence_by_store_day` | store + day | business_date, store_id, delivered_orders, on_time_orders, sla_adherence |
| `daily_store_sku_demand` | store + SKU + day | business_date, store_id, sku_id, units_sold, gross_sales |

If you add fields, document them. Use consistent names and types. `orders_by_store_hour` and `revenue_by_store_hour` built from synthetic fixtures must carry a provenance flag or be clearly identified in the README/report.

## 6.5 Commands and proof

Your README must include copyable commands equivalent to:

```bash
# From repository root
unzip -o data/source/dark_store_custom_dataset.zip -d data/raw
python -m venv .venv
source .venv/Scripts/activate
python -m pip install -r batch/requirements.txt
python -m pip install -e ./batch
python -m quickcart_batch.run --input data/raw/dark_store_custom_dataset --output data/lake
python -m pytest batch/tests -q
```

Make the actual module name and arguments match your implementation and README.

**Acceptance criteria:** all expected input files are discovered; source counts are recorded; key integrity tests pass or are listed as explicit exceptions; demand reconciliation is measured; Bronze/Silver/Gold outputs are readable Parquet; synthetic hourly/SLA outputs are clearly labelled; one command reproduces the pipeline.

**Handoff to Ishan:** run command, output paths, Gold table schemas/grain, quality report, exception counts, synthetic-vs-historical provenance and refresh assumptions.

---

# 7. Ankita — ML Engineer

**Branch:** `feature/ankita-ml`  
**Owned folder:** `ml/`  
**Goal:** Build two independently trainable and callable models: real-time delivery ETA regression and four-hour store-SKU demand forecasting. Do not wait for Ishan's order service or Rutik's cleaned Parquet.

## 7.1 Your standalone architecture

```text
Raw reference/history CSVs (read-only)
             |
             v
     ML-specific preprocessing
             |
       +-----+---------------------+
       |                           |
       v                           v
Synthetic ETA training       Daily demand history
examples with explicit       + documented synthetic
label-generation rules       intraday allocation
       |                           |
       v                           v
ETA regression model         Four-hour demand model
       |                           |
       v                           v
predict_eta(features)        forecast_demand(frame)
       |                           |
       +------ local CLI / tests --+
                    |
                    v
        metrics + CSV/JSON outputs
```

**Independence rule:** Read source CSVs directly from `data/raw/` and implement your own small preprocessing functions inside `ml/`. Do not import Rutik's batch code. Do not require Ishan's API to test inference.

## 7.2 Work inside these paths

```text
ml/
  README.md
  requirements.txt
  config/
  src/quickcart_ml/
    data/
    eta/
    demand/
    common/
  tests/
  reports/                  # metrics and compact reports
  artifacts/                # generated model files; document what is committed
```

Do not write to shared `artifacts/models/` while working independently. Keep your training outputs inside `ml/artifacts/`; Ishan can decide the final artifact location during integration. Do not commit a large generated training dataset.

## 7.3 Model A — delivery-time prediction

**Target:** `delivery_minutes = delivered_at - order_placed_at`.

The source data does not contain real delivery completion timestamps. Create synthetic training labels during the event using a documented simulator-style formula and noise. Possible input features:

- store-to-customer distance;
- rider-to-store distance or an availability proxy;
- number of distinct basket items and total quantity;
- store active-order queue size;
- rainfall/weather scenario;
- order hour/day;
- picking/packing complexity.

Keep the feature set small and numeric. Do not include IDs as if they were meaningful numeric quantities. A simple fallback ETA formula must be available if the trained model cannot load.

## 7.4 Model B — four-hour demand forecast

**Target:** expected units per store-SKU over the next 240 minutes.

The supplied demand data is daily. It does not provide genuine four-hour observed labels. Therefore:

1. Use the daily historical demand, weather and festival context as the baseline source.
2. Define a documented intraday distribution profile whose 24 hourly weights sum to 1 for each day/profile.
3. Generate synthetic hourly demand examples from the daily totals using a fixed random seed and clear assumptions.
4. Label those records synthetic. Do not claim they are observed hourly transactions.
5. Create rolling lags and time/context features without allowing future target information into training features.
6. Train a simple baseline and one ML model. Compare them on a time-based holdout where possible.
7. Aggregate the next four hourly predictions into `predicted_units` for the 240-minute horizon.

Recommended output columns:

`forecast_time`, `store_id`, `sku_id`, `horizon_minutes`, `predicted_units`, `model_version`.

Restock calculation:

`recommended_restock_qty = max(0, predicted_units_4h + safety_stock - available_stock)`.

Treat `available_stock` as an input to the restock calculator, not a value Ankita should obtain from Ishan's Redis during independent development. Use a local CSV/JSON fixture for testing.

## 7.5 Complete build steps

1. From the repository root, create/activate `.venv` (`python -m venv .venv`; Git Bash: `source .venv/Scripts/activate`). Install `ml/requirements.txt`.
2. Create `ml/pyproject.toml` and install your package with `python -m pip install -e ./ml`.
3. Extract the source archive into `data/raw/` if it is not already extracted. Do not modify source CSVs.
4. Implement a local data loader for the source store/SKU/history/weather/calendar files.
5. Implement and test the synthetic ETA label generator. Save a compact data dictionary explaining each feature, unit, range and label-generation assumption.
6. Split ETA data into train and holdout sets. Train a simple baseline first, then a candidate regression model. Record MAE and RMSE. Do not report synthetic holdout metrics as real-world delivery accuracy.
7. Implement `predict_eta(feature_dict)` with validation, model loading once, a documented response schema and a deterministic fallback.
8. Implement daily-to-hourly demand disaggregation with a fixed seed and explicit intraday profile. Check that allocated hourly units reconcile to the source daily totals within the chosen integer-allocation rule.
9. Build leak-free four-hour target windows and time-based train/validation/test splits.
10. Compare a moving-average baseline with a candidate model. Record MAE/RMSE or WAPE and per-store/SKU coverage.
11. Implement `forecast_demand(input_frame)` and the restock calculator as callable functions independent of any web API or Redis connection.
12. Create a CLI that trains models, evaluates them, saves outputs and runs a sample inference.
13. Add unit tests for input validation, non-negative predictions, 240-minute horizon, output schema, fixed-seed reproducibility and restock arithmetic. In your README, document model location/size, feature types/units, provenance, metrics, public signatures, fallback and sample request/response for Ishan.

## 7.6 Required public interfaces

- `predict_eta(features: dict) -> dict` containing `predicted_delivery_minutes`, `model_version`, `scoring_latency_ms`.
- `forecast_demand(frame) -> DataFrame` with the agreed forecast columns.
- `calculate_restock(forecast, available_stock, safety_stock) -> DataFrame` with `recommended_restock_qty`.

---

# 8. Harsh — Full-stack Developer

**Branch:** `feature/harsh-fullstack`  
**Owned folder:** `frontend/`  
**Goal:** Build the full customer and operations experience with a standalone FastAPI backend and a local mock repository/event source. Do not wait for Ishan's Redis/order service or Siddhi's Kafka producer.

## 8.1 Your standalone architecture

```text
React customer + operations UI
             |
       HTTP + WebSocket
             |
       FastAPI backend
             |
       Service interfaces
             |
   Local mock repository
    | seeded stores/SKUs
    | example orders
    | simulated inventory
    | mock rider positions
    | controlled state changes
             |
       mock event publisher
       (development only)
```

The frontend must communicate with the backend through HTTP and WebSocket. It must not read CSV files directly and must not connect directly to Redis or Kafka.

## 8.2 Work inside these paths

```text
frontend/
  README.md
  .gitignore
  backend/
    requirements.txt
    app/
      main.py
      routes/
      schemas/
      services/
      adapters/mock_repository.py
      adapters/mock_event_publisher.py
    tests/
  web/
    package.json
    src/
      pages/
      components/
      api/
      hooks/
      types/
      fixtures/
```

Keep mock data in `frontend/web/src/fixtures/` or the backend's local fixture adapter. Keep the mock adapter clearly separate from the future live adapter.

## 8.3 Backend endpoints to implement

Use the paths in `docs/INTEGRATION_CONTRACTS.md`:

| Method | Endpoint | Development behaviour |
|---|---|---|
| GET | `/api/v1/health` | Backend health |
| GET | `/api/v1/stores` | Return mock store list |
| GET | `/api/v1/stores/{store_id}/inventory` | Return mock inventory |
| POST | `/api/v1/orders` | Validate request and create a mock order response |
| GET | `/api/v1/orders/{order_id}` | Return order status and ETA |
| GET | `/api/v1/ops/overview` | Return current mock operational KPIs |
| GET | `/api/v1/ops/restock` | Return mock forecast/restock records |
| WS | `/ws/v1/quickcart` | Push development order/inventory/rider/alert updates |

`/api/v1/health` is an extra local health endpoint. Keep response field names aligned with the existing contract. Where a live business decision is not available, make the mock response visibly identified as development/mock mode.

## 8.4 Complete build steps

1. From `frontend/backend/`, create and activate a backend environment: `python -m venv .venv`; Git Bash: `source .venv/Scripts/activate`; PowerShell: `.\.venv\Scripts\Activate.ps1`.
2. Create `frontend/backend/requirements.txt` with FastAPI, an ASGI server, Pydantic and test dependencies. Install with `python -m pip install -r requirements.txt`.
3. Define Pydantic request/response schemas from the shared API contract. Keep the route handlers thin.
4. Implement `mock_repository.py` with deterministic sample stores, inventory and order state. Do not hard-code values in React components.
5. Implement the listed HTTP routes against the mock repository. Validate malformed baskets and unknown IDs.
6. Implement a WebSocket manager and mock publisher that emits valid message envelopes at a controlled interval or when a mock state transition occurs.
7. Add backend tests for status codes, schema shape and WebSocket connection/message envelope.
8. Create the React application under `frontend/web/` (for example, `npm create vite@latest web -- --template react-ts` from `frontend/`, then `cd web` and `npm install`). Keep `node_modules/` and build output ignored in `frontend/.gitignore`.
9. Build two areas: customer ordering/tracking and store operations. The customer area should show catalogue, basket, order state and ETA. The operations area should show orders, store stock, low-stock/SLA alerts, riders and restock recommendations.
10. Create an API client and WebSocket hook. All UI data must come from the backend, even when the backend is using its local mock adapter.
11. Make connection status visible. Add reconnect handling for WebSocket interruptions.
12. Run both apps on separate local ports and verify a new order appears in operations without manual refresh.
13. Document start/reset commands and keep the mock adapter boundary replaceable by Ishan's live adapters.

## 8.5 Required WebSocket message envelope

```json
{
  "type": "order.updated",
  "event_time": "2026-12-12T12:31:00Z",
  "data": {
    "order_id": "ORD-10001",
    "status": "picking"
  }
}
```

Initial message types: `order.updated`, `inventory.updated`, `rider.location`, `alert.created`, `metrics.snapshot`, and `forecast.updated`.

## 8.6 Commands, acceptance and handoff

Backend (from `frontend/backend/`):

```bash
uvicorn app.main:app --reload --port 8000
```

Frontend (from `frontend/web/`):

```bash
npm install
npm run dev
```


---

# 9. Kshitij — QA & Reliability Engineer

**Branch:** `feature/kshitij-qa`  
**Owned folder:** `tests/`  
**Goal:** Build a standalone quality and performance test toolkit based on the agreed contracts and supplied source data. Do not wait for the application modules to exist. Clearly distinguish tests runnable now from tests that require later integration.

## 9.1 Your standalone architecture

```text
Source dataset + agreed event/API contracts
                   |
        +----------+-----------+
        |                      |
        v                      v
 Dataset validation       Contract fixtures
        |                 (valid / invalid)
        v                      |
 Source-quality report    Schema/logic checks
                               |
                  +------------+-----------+
                  |                        |
                  v                        v
          Acceptance scenarios      Load/failure scripts
          (black-box API tests)     (configurable target)
                  |                        |
                  +------------+-----------+
                               |
                         Test reports
```

## 9.2 Work inside these paths

```text
tests/
  README.md
  requirements.txt
  pytest.ini
  contracts/
    schemas/
    fixtures/valid/
    fixtures/invalid/
  dataset/
  acceptance/
  load/
  resilience/
  reports/                 # generated; normally do not commit
```

Do not edit production modules to make tests pass. You own the test toolkit and runbooks, not another member's implementation.

## 9.3 Complete build steps

1. From the repository root, create/activate `.venv` (`python -m venv .venv`; Git Bash: `source .venv/Scripts/activate`) and install `tests/requirements.txt`.
2. Read `docs/INTEGRATION_CONTRACTS.md` and create valid/invalid fixtures for the common event envelope and each input topic.
3. Implement schema tests: required fields, types, timestamp format, numeric ranges, unique event IDs in fixtures and invalid payload rejection.
4. Implement dataset checks directly against the supplied source ZIP/CSV files. Do not import Rutik's ETL code. Check expected files/rows, key uniqueness, foreign keys, order-line reconciliation, order-value reconciliation, demand reconciliation and the known assortment exception.
5. Make the test report disclose that source timestamps are at midnight and that inventory, rider history and real delivery labels are absent.
6. Create a table-driven order acceptance specification: complete basket available, one SKU unavailable, store outside assortment, no store can fulfil basket, concurrent requests for the final unit, duplicate order request, no rider available, cancellation/release behaviour and order older than ten minutes.
7. Implement black-box API tests that read `QUICKCART_BASE_URL` from the environment. If no target exists, mark these integration tests as skipped with a clear reason; do not fabricate a passing integration result.
8. Create load-test scripts that read the target URL and event rate from environment/configuration. Keep a safe low-rate local default. Document how to run a sustained 5,000 events/sec test only after Ishan publishes the integrated stack and capacity plan.
9. Write a resilience runbook for broker and stream-worker failure: preconditions, injection command supplied by the platform owner, expected lag/recovery observations and reconciliation queries. Do not kill infrastructure you did not start or do not own.
10. Create a report format showing test name, status, evidence, environment and timestamp. Separate `PASS`, `FAIL`, `SKIP` and `NOT RUN`.
11. Run the independent dataset and contract tests locally, commit the test suite, and document the remaining integration tests that require Ishan's system.

## 9.4 Test layers and honest status

| Test layer | Can be developed independently? | Expected first-phase result |
|---|---|---|
| Event schema tests | Yes | Runnable and passing against fixtures |
| Source dataset validation | Yes | Runnable; exceptions documented |
| Gold schema/quality checks | Yes, with fixtures | Runnable against fixture outputs/schema |
| Order acceptance scenarios | Test specification yes | Harness prepared; live execution later |
| API black-box tests | Harness yes | Skipped until target API is available |
| Load benchmark | Harness yes | Small local smoke test; full target later |
| Broker/worker failure | Runbook yes | Not run until integrated platform exists |
| End-to-end event reconciliation | Specification yes | Final run after integration |

## 9.5 Commands, acceptance and handoff

```bash
python -m pytest tests -q
```

A fresh environment must run schema and source-data tests; dataset checks must disclose known anomalies; acceptance scenarios must cover concurrent inventory reservation and order lifecycle; API/load tests must skip honestly if no target exists; the failure runbook must define preconditions/evidence; reports must distinguish `PASS`, `FAIL`, `SKIP` and `NOT RUN`. Hand Ishan the test command, fixtures, acceptance scenarios, source-quality report, load instructions and resilience runbook.

---

# 10. Ishan — Integration and platform phase (start only after five handoffs)

**Branch:** `feature/ishan-platform-order`  
**Owned folders:** `services/`, `infra/`, platform/bootstrap work and integration wiring.

Ishan does not begin the application implementation while the five independent modules are still being developed. During the independent phase, Ishan may answer questions, protect the shared contracts and check branch status, but should not create dependencies by changing common files.

## 10.1 Entry gate: all five branches must be ready

Do not begin integration until each member has supplied:

- branch pushed to GitHub;
- latest commit hash;
- module README and exact start command;
- exact test/validation command and result;
- sample output or evidence;
- interface/schema summary;
- known limitations and any proposed contract change.

Use the checklist below:

| Owner | Branch | Required handoff |
|---|---|---|
| Siddhi | `feature/siddhi-streaming` | Events, topics, Spark outputs and run instructions |
| Rutik | `feature/rutik-batch-etl` | Data-quality report, Parquet paths and Gold schemas |
| Ankita | `feature/ankita-ml` | Models, inference functions, metrics and forecast schema |
| Harsh | `feature/harsh-fullstack` | FastAPI/UI, WebSocket contracts and run instructions |
| Kshitij | `feature/kshitij-qa` | Tests, fixtures, load scripts and resilience runbook |

## 10.2 Integration architecture to implement

```text
                 Ishan's platform and Redis state
                              |
          +-------------------+-------------------+
          |                   |                   |
          v                   v                   v
   Siddhi Kafka/Spark    Ankita ML APIs      Harsh FastAPI/UI
          |                   |                   |
          v                   v                   v
   Stream metrics       ETA + forecast      Live customer/ops
          |                   |                   |
          +-------------------+-------------------+
                              |
                       QuickCart services
                              |
           Rutik Parquet/Gold + Kshitij test suite
```

## 10.3 Integration sequence

1. Review each branch without changing the member's code first. Run its README instructions from a clean clone.
2. Compare Siddhi event samples to the common envelope and topic/key contract.
3. Compare Rutik's Gold schemas and provenance to the dashboard requirements.
4. Load Ankita's model through the public inference function; test fallback and forecast output.
5. Run Harsh's UI against its mock adapter, then replace the mock backend adapter with live service/API calls. Do not rewrite the UI merely to connect it.
6. Run Kshitij's schema/dataset tests. Resolve any interface discrepancies before full integration.
7. Merge reviewed feature branches into `develop` using PRs. A sensible first order is batch data, streaming, ML, frontend, QA; adjust if a specific interface dictates another order.
8. Implement shared infrastructure: Docker Compose, Kafka platform settings, Redis, Spark runtime, network/ports, environment config, health checks and startup order.
9. Implement reference-data bootstrap into Redis using the eligible store-SKU assortment and initial inventory policy.
10. Implement order routing: nearest eligible store, full-basket stock check, atomic reservation, next-store fallback and no-store response.
11. Connect rider events to rider state. Connect stream metrics to the agreed Redis metrics keys. Keep Spark analytics from independently decrementing operational stock.
12. Connect ETA inference to order creation and demand forecast output to replenishment/ops views.
13. Replace Harsh's mock adapter with live data adapters; keep mock mode available for UI development, not for the final live demo.
14. Run full end-to-end, concurrency, throughput, p95 and failure-recovery tests with Kshitij.
15. Merge the verified integrated system to `main` only for final submission.

## 10.4 Critical platform invariants

- `available_stock = on_hand_stock - reserved_stock`.
- Reserve an entire basket atomically or reserve none of it.
- A duplicate event/order must not decrement stock twice.
- Cancellation must release a reservation at most once.
- Store eligibility requires every basket SKU to be in that store's active assortment and available quantity.
- Kafka partitions do not equal broker redundancy. A broker failure demo requires broker replication; a stream-worker failure demo requires checkpoint/recovery and idempotent sinks.
- Redis is operational hot state; Parquet is historical analytical storage.
- Live dashboard data must originate from simulator events through the running application.

---

# 11. Final independent-branch handoff form

Each member sends Ishan this completed message with their branch push:

```text
Name:
Role:
Feature branch:
Latest commit: (git log -1 --oneline)
Owned folders changed:
Setup command:
Run command:
Test command:
Test result: PASS / FAIL / PARTIAL
Output/evidence location:
Public interfaces and schemas:
Known limitations:
Anything requiring Ishan's integration:
```

## 12. Definition of “independent module complete”

A branch is ready only when its module runs without another member's branch/process; setup and run commands are reproducible; inputs, outputs and limitations are documented; tests are repeatable; generated data/secrets/local environments are not committed; code changes stay within the owner's folder; the latest commit is pushed to the correct feature branch; and the member can explain and demonstrate the module.

**Phase 1 ends when all five feature branches and handoffs are ready. Ishan then begins platform/order-orchestration and integration work.**

