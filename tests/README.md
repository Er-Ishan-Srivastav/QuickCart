# QuickCart Team 5 — QA & Reliability Toolkit

**Owner:** Kshitij Dhiraj Jaiswal  
**Branch:** `feature/kshitij-qa`  
**Owned path:** `tests/`

## 1. Purpose

This folder contains independent QA assets for QuickCart:

- Kafka event contract schemas, positive/negative fixtures and automated validation tests.
- Source CSV dataset checks for required files, documented row counts, identifier uniqueness, order/item references, assortment exceptions, order-value reconciliation and daily-demand reconciliation where the CSV headers provide the required fields.
- Order acceptance scenarios for full-basket selection, inventory reservation, concurrency, duplicate requests and cancellation.
- Black-box API smoke tests that are skipped honestly until `QUICKCART_BASE_URL` is configured.
- A controlled HTTP load smoke-test script and a broker/Spark failure runbook.

This module does not import another member's code or start/stop their services. All test fixtures are local and deterministic.

## 2. Setup from the repository root

Create the shared virtual environment if you do not already have one.

**PowerShell:**

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r tests/requirements.txt
```

**Git Bash:**

```bash
python -m venv .venv
source .venv/Scripts/activate
python -m pip install -r tests/requirements.txt
```

## 3. Run the independent tests

From the repository root:

```bash
python -m pytest tests -q
```

Run only contract tests:

```bash
python -m pytest tests/contracts -v
```

Run the fast helper tests:

```bash
python -m pytest tests -m unit -v
```

The API tests are marked `integration`. With no target configured, they report `SKIPPED`; that is intentional and must not be reported as a passing live API test.

## 4. Run source dataset validation

First extract the supplied archive from the repository root.

**PowerShell:**

```powershell
Expand-Archive -Path .\data\source\dark_store_custom_dataset.zip -DestinationPath .\data\raw -Force
```

**Git Bash:**

```bash
unzip -o data/source/dark_store_custom_dataset.zip -d data/raw
```

Run the validator:

```bash
python tests/dataset/validate_dataset.py --input data/raw --output tests/reports/source_quality.json
```

Then run the dataset pytest:

```bash
python -m pytest tests/dataset -v
```

The validator uses the exact source filenames and row-count expectations in `docs/DATASET_HANDOFF.md`. It streams the 2.4-million-row daily-demand CSV rather than loading the full file into memory.

Column names are matched using conservative aliases in `tests/dataset/validator.py`. When a required field cannot be identified, the related reconciliation is reported as `NOT RUN`; it does not guess. Inspect `README_DATA_DICTIONARY.txt` and extend the relevant alias tuple only when the actual column header is confirmed. Known historical assortment exceptions are counted and reported, not silently dropped or treated as eligible live assortment.

The source limitations are recorded in the JSON report: midnight-only timestamps, no actual inventory/rider/customer-location history, no actual delivery-completion labels, inconsistent category mappings and illustrative store coordinates.

## 5. Run API smoke tests after integration

Start the integrated QuickCart API using the command supplied by Harsh/Ishan. Then set the target base URL.

**PowerShell:**

```powershell
$env:QUICKCART_BASE_URL = "http://127.0.0.1:8000"
python -m pytest tests/acceptance -m integration -v
```

**Git Bash:**

```bash
export QUICKCART_BASE_URL="http://127.0.0.1:8000"
python -m pytest tests/acceptance -m integration -v
```

Current smoke checks call `GET /api/v1/health` and `GET /api/v1/stores`. The health route is an additional local endpoint listed in the QA playbook; the stores route is in the shared integration contract. Response-specific assertions should be expanded only after the final response schema is published.

## 6. Load-test smoke run

The load script targets a read-only HTTP endpoint and defaults to 1 request/second for 30 seconds.

```bash
python tests/load/http_load.py --duration 30 --rps 1
```

Set `QUICKCART_BASE_URL` before running. The script writes per-request evidence to `tests/reports/http_load_results.csv` and prints actual throughput, p50 and p95 latency. Rates above 20 RPS require `--allow-high-rate` and capacity approval from Ishan. This HTTP script is not a Kafka producer and does not prove a 5,000 events/second pipeline target.

See `tests/load/README.md` for the controlled high-rate procedure.

## 7. Acceptance and resilience work

- `tests/acceptance/ORDER_ACCEPTANCE_SCENARIOS.md` contains the black-box order scenarios. They remain `SPEC ONLY` until the order service exists. Some expected outcomes (idempotency header, no-rider policy and stale-order policy) need confirmation from Ishan; they are deliberately not guessed.
- `tests/resilience/RESILIENCE_RUNBOOK.md` contains broker and Spark worker failure preconditions, observations, evidence and pass criteria. Both remain `NOT RUN` until Ishan supplies an isolated environment and exact failure-injection commands.

## 8. Status definitions

| Status | Meaning |
|---|---|
| `PASS` | The check was executed and its stated assertion passed. |
| `FAIL` | The check was executed and its assertion failed. |
| `SKIP` | The test was deliberately skipped because a required target/input is unavailable. |
| `NOT RUN` | The check is documented but could not be executed, commonly because an actual column mapping or integrated component is not yet available. |

Never convert a `SKIP` or `NOT RUN` result into `PASS`. Save command output and generated JSON/CSV evidence under `tests/reports/` locally; generated reports are ignored by Git unless a compact report is deliberately selected for handoff.

## 9. Handoff to Ishan

Before marking the module complete, provide:

```text
Name: Kshitij Dhiraj Jaiswal
Role: QA & Reliability Engineer
Feature branch: feature/kshitij-qa
Latest commit: (git log -1 --oneline)
Owned folders changed: tests/
Setup command: python -m pip install -r tests/requirements.txt
Run command: python -m pytest tests -q
Dataset command: python tests/dataset/validate_dataset.py --input data/raw --output tests/reports/source_quality.json
API command: QUICKCART_BASE_URL=<integrated-api-url> python -m pytest tests/acceptance -m integration -v
Load command: python tests/load/http_load.py --duration 30 --rps 1
Test result: PASS / FAIL / PARTIAL (explain skipped/not-run layers)
Output/evidence location: tests/reports/
Public interfaces and schemas: tests/contracts/schemas/*.json
Known limitations: See reports and tests/resilience/RESILIENCE_RUNBOOK.md
Anything requiring Ishan's integration: API target, final response schemas, order-policy decisions, controlled concurrency run, Kafka/Spark failure injection and end-to-end reconciliation.
```
