"""Run historical Bronze, Silver and Gold ETL plus live Gold on a schedule."""
import os
import subprocess
import time
from datetime import datetime, timezone


INTERVAL_SECONDS = max(300, int(os.getenv("BATCH_INTERVAL_SECONDS", "86400")))
RUN_ON_START = os.getenv("BATCH_RUN_ON_START", "true").lower() in {"1", "true", "yes"}
SPARK_SUBMIT = os.getenv("SPARK_SUBMIT", "spark-submit")
JOBS = ("batch/build_bronze.py", "batch/build_gold.py", "batch/build_live_gold.py")


def run_cycle():
    started = datetime.now(timezone.utc).isoformat()
    results = []
    print(f"batch scheduler cycle started at {started}", flush=True)
    for job in JOBS:
        command = [SPARK_SUBMIT, "--master", "local[*]", job]
        print(f"running: {' '.join(command)}", flush=True)
        result = subprocess.run(command, check=False)
        results.append({"job": job, "returncode": result.returncode})
        if result.returncode != 0:
            print(f"batch scheduler job failed: {job} rc={result.returncode}", flush=True)
            return False
    print(f"batch scheduler cycle completed: {results}", flush=True)
    return True


def main():
    if RUN_ON_START:
        run_cycle()
    while True:
        time.sleep(INTERVAL_SECONDS)
        run_cycle()


if __name__ == "__main__":
    main()
