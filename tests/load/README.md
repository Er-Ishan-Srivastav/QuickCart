# Load-test instructions

The included `http_load.py` performs a controlled GET load against an API endpoint. It records HTTP status and latency per request and prints throughput, p50 and p95 latency.

## Safe local smoke test

PowerShell:

```powershell
$env:QUICKCART_BASE_URL = "http://127.0.0.1:8000"
python tests/load/http_load.py --duration 30 --rps 1
```

Git Bash:

```bash
export QUICKCART_BASE_URL="http://127.0.0.1:8000"
python tests/load/http_load.py --duration 30 --rps 1
```

The default target path is `/api/v1/health`. Change it with `--path` when the platform owner specifies a stable read-only endpoint.

## Higher-rate testing

Rates above 20 HTTP requests/second require `--allow-high-rate`, a target environment approved by Ishan, and a documented capacity plan. Example syntax only:

```bash
python tests/load/http_load.py --duration 60 --rps 100 --concurrency 100 --allow-high-rate
```

Do not run a 5,000 events/second test against a shared or production-like service until the platform owner approves the environment, event source, capacity limit, observability and stop criteria. This HTTP script does not generate Kafka events and cannot prove Kafka/Spark throughput.
