"""Send measured QuickCart telemetry to the Saarthi hackathon grader."""
import json
import time
from datetime import datetime, timezone

import requests

from services.config import settings
from services.saarthi_metrics import SaarthiMetricsCollector
from services.redis_client import get_redis


def main():
    if not settings.saarthi_beacon_key:
        raise SystemExit(
            "SAARTHI_BEACON_KEY is missing. Generate a key in Saarthi and set it in .env."
        )
    if not settings.saarthi_api_key:
        raise SystemExit("SAARTHI_API_KEY is missing. Set the grader's publishable apikey in .env.")

    redis_client = get_redis()
    collector = SaarthiMetricsCollector(redis_client=redis_client)
    headers = {
        "apikey": settings.saarthi_api_key,
        "Content-Type": "application/json",
    }
    interval = max(10, settings.saarthi_beacon_interval_seconds)
    print(
        f"Saarthi beacon enabled: hack={settings.saarthi_hack}, "
        f"team={settings.saarthi_team}, interval={interval}s",
        flush=True,
    )

    try:
        while True:
            started = time.monotonic()
            try:
                metrics = collector.collect()
            except Exception as exc:
                print(f"Saarthi metric collection failed: {type(exc).__name__}", flush=True)
                remaining = interval - (time.monotonic() - started)
                if remaining > 0:
                    time.sleep(remaining)
                continue
            payload = {
                "action": "hack_beacon",
                "hack": settings.saarthi_hack,
                "team": settings.saarthi_team,
                "key": settings.saarthi_beacon_key,
                "m": metrics,
            }
            sent_at = datetime.now(timezone.utc).isoformat()
            try:
                response = requests.post(
                    settings.saarthi_beacon_url,
                    headers=headers,
                    json=payload,
                    timeout=settings.saarthi_timeout_seconds,
                )
                redis_client.hset("qc:saarthi:beacon", mapping={
                    "last_attempt_at": sent_at,
                    "last_http_status": str(response.status_code),
                    "last_metrics": json.dumps(metrics, separators=(",", ":")),
                    "last_error": "" if response.ok else f"HTTP {response.status_code}",
                })
                if response.ok:
                    print(
                        json.dumps({
                            "saarthi_beacon": "accepted",
                            "http_status": response.status_code,
                            "metrics": metrics,
                        }),
                        flush=True,
                    )
                else:
                    print(f"Saarthi beacon rejected: HTTP {response.status_code}", flush=True)
            except requests.RequestException as exc:
                redis_client.hset("qc:saarthi:beacon", mapping={
                    "last_attempt_at": sent_at,
                    "last_http_status": "",
                    "last_metrics": json.dumps(metrics, separators=(",", ":")),
                    "last_error": type(exc).__name__,
                })
                print(f"Saarthi beacon request failed: {type(exc).__name__}", flush=True)

            remaining = interval - (time.monotonic() - started)
            if remaining > 0:
                time.sleep(remaining)
    finally:
        collector.close()


if __name__ == "__main__":
    main()
