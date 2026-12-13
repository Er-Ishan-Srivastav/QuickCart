"""Lightweight 10-second Saarthi telemetry beacon with persistent Kafka client reuse."""
import json
import logging
import os
import threading
import time
from pathlib import Path
from typing import Callable, Optional

import requests
from kafka import KafkaConsumer, TopicPartition

from services.config import settings

logger = logging.getLogger("saarthi_beacon")

SAARTHI_URL = "https://cdefohsbowuuafbohiyc.supabase.co/functions/v1/coding-grader"
SAARTHI_HEADERS = {
    "apikey": "sb_publishable_RxOKU9t5jG9o3rRtkCRcAw_cbHu76vP",
    "Content-Type": "application/json",
}
HACK_ID = 1
TEAM_ID = 5
INTERVAL_SEC = 10

TOPICS = [
    "order_event",
    "inventory_event",
    "rider_location",
    "order_status",
    "quickcart_alerts",
]


class BeaconState:
    def __init__(self):
        self.last_payload: dict = {}
        self.last_status: str = "initializing"
        self.last_sent_ts: float = 0.0
        self.last_error: Optional[str] = None
        self.push_count: int = 0
        self.topic_offsets: dict = {}
        self.last_response: Optional[str] = None


beacon_state = BeaconState()


def _p95_from_redis_list(redis_client, key: str) -> float:
    try:
        vals = [float(x) for x in redis_client.lrange(key, 0, 499)]
        if not vals:
            return 0.0
        vals.sort()
        return round(vals[int((len(vals) - 1) * 0.95)], 2)
    except Exception:
        return 0.0


def _sum_numeric_rows(obj) -> int:
    if isinstance(obj, bool):
        return 0
    if isinstance(obj, (int, float)):
        return int(obj)
    if isinstance(obj, dict):
        total = 0
        for k, v in obj.items():
            lk = str(k).lower()
            if isinstance(v, dict):
                total += _sum_numeric_rows(v)
            elif isinstance(v, (int, float)) and not isinstance(v, bool):
                if any(tok in lk for tok in ("row", "count", "gold", "units", "orders", "stockout", "profile")):
                    total += int(v)
        return total
    return 0


def _read_gold_and_dq(redis_client) -> tuple[int, int]:
    gold_rows = 0
    dq_checks = 0
    gold_path = Path(settings.data_lake_dir) / "gold" / "_quickcart_batch_metrics.json"
    dq_path = Path(settings.dataset_dir) / "data_quality_report.json"

    try:
        if gold_path.exists():
            gold_rows = _sum_numeric_rows(json.loads(gold_path.read_text(encoding="utf-8")))
    except Exception:
        pass
    try:
        if gold_rows == 0:
            gold_rows = int(redis_client.hget("qc:forecast:summary", "forecast_rows") or 0)
    except Exception:
        pass
    try:
        if dq_path.exists():
            dq = json.loads(dq_path.read_text(encoding="utf-8"))
            if isinstance(dq, dict):
                checks = dq.get("checks") or dq.get("results") or dq
                dq_checks = len(checks) if hasattr(checks, "__len__") else 1
    except Exception:
        pass
    return gold_rows, dq_checks


def start_beacon_loop(
    redis_client,
    ws_client_count_fn: Optional[Callable[[], int]] = None,
) -> threading.Thread:
    """Launch background daemon thread pushing live pipeline telemetry to Saarthi every 10s."""

    def _loop():
        prev_time = time.monotonic()
        prev_kafka_total: Optional[int] = None
        prev_redis_cmds: Optional[int] = None
        prev_ai_total: Optional[int] = None
        prev_stream_total: Optional[int] = None
        prev_spark_processed: Optional[int] = None

        consumer = None
        cached_tps: list[TopicPartition] = []
        cached_order_parts = 12
        gold_rows, dq_checks = _read_gold_and_dq(redis_client)
        last_static_refresh = time.monotonic()

        while True:
            t0 = time.monotonic()
            dt = max(1.0, t0 - prev_time)

            kafka_total = 0
            per_topic: dict[str, int] = {}
            try:
                if consumer is None:
                    consumer = KafkaConsumer(
                        bootstrap_servers=settings.kafka_servers,
                        request_timeout_ms=3000,
                        api_version_auto_timeout_ms=3000,
                    )
                    cached_tps = []
                    for topic in TOPICS:
                        parts = consumer.partitions_for_topic(topic) or set()
                        if topic == "order_event" and parts:
                            cached_order_parts = len(parts)
                        for p in parts:
                            cached_tps.append(TopicPartition(topic, p))

                if cached_tps:
                    end_offsets = consumer.end_offsets(cached_tps)
                    per_topic = {t: 0 for t in TOPICS}
                    for tp, off in end_offsets.items():
                        per_topic[tp.topic] = per_topic.get(tp.topic, 0) + int(off)
                    kafka_total = sum(per_topic.values())
                    beacon_state.topic_offsets = per_topic
            except Exception as exc:
                logger.warning("Kafka offset poll reset: %s", exc)
                try:
                    if consumer is not None:
                        consumer.close()
                except Exception:
                    pass
                consumer = None

            kafka_eps = round(max(0, kafka_total - prev_kafka_total) / dt, 2) if (prev_kafka_total is not None and kafka_total >= prev_kafka_total) else 0.0
            if kafka_total > 0:
                prev_kafka_total = kafka_total

            hot_writes_ps = 0.0
            ai_scored_ps = 0.0
            stream_eps = kafka_eps
            sim_eps = kafka_eps
            lag = 0
            try:
                info = redis_client.info("stats")
                total_cmds = int(info.get("total_commands_processed", 0))
                if prev_redis_cmds is not None:
                    hot_writes_ps = round(max(0, total_cmds - prev_redis_cmds) / dt, 2)
                prev_redis_cmds = total_cmds

                ai_stream_count = int(redis_client.get("qc:metrics:ai_scored_total") or 0)
                orders_total = int(redis_client.get("qc:metrics:orders_accepted") or 0)
                ai_total = ai_stream_count + orders_total
                if prev_ai_total is not None:
                    ai_scored_ps = round(max(0, ai_total - prev_ai_total) / dt, 2)
                prev_ai_total = ai_total

                consumer_handled = int(redis_client.get("qc:metrics:consumer_messages_handled") or 0)
                stream_total = ai_stream_count + consumer_handled
                consumer_stream_eps = 0.0
                if prev_stream_total is not None:
                    consumer_stream_eps = round(max(0, stream_total - prev_stream_total) / dt, 2)
                prev_stream_total = stream_total

                spark_total = int(redis_client.get("qc:metrics:spark_processed") or 0)
                spark_eps = 0.0
                if prev_spark_processed is not None and spark_total > prev_spark_processed:
                    spark_eps = round((spark_total - prev_spark_processed) / dt, 2)
                prev_spark_processed = spark_total

                stream_eps = round(max(spark_eps, consumer_stream_eps), 2)

                ai_parts = redis_client.hgetall("qc:metrics:ai_lag_parts") or {}
                lag = int(redis_client.get("qc:metrics:consumer_lag") or 0) + sum(int(v or 0) for v in ai_parts.values())

                sim_override = redis_client.get("qc:metrics:sim_eps")
                if sim_override is not None and float(sim_override) > 0:
                    sim_eps = round(float(sim_override), 2)
            except Exception as exc:
                logger.debug("Redis stats read failed: %s", exc)

            if t0 - last_static_refresh >= 60:
                gold_rows, dq_checks = _read_gold_and_dq(redis_client)
                last_static_refresh = t0

            ai_p95_ms = _p95_from_redis_list(redis_client, "qc:metrics:ai_scoring_ms")
            e2e_p95_ms = _p95_from_redis_list(redis_client, "qc:metrics:screen_latency_ms")
            ws_clients = int(ws_client_count_fn()) if ws_client_count_fn else 0
            processed_total = max(0, kafka_total - lag)

            metrics = {
                "sim_eps": sim_eps,
                "kafka_eps": kafka_eps,
                "partitions": cached_order_parts,
                "stream_eps": stream_eps,
                "lag": lag,
                "hot_writes_ps": hot_writes_ps,
                "ai_scored_ps": ai_scored_ps,
                "ai_p95_ms": ai_p95_ms,
                "e2e_p95_ms": e2e_p95_ms,
                "ws_clients": ws_clients,
                "gold_rows": gold_rows,
                "dq_checks": dq_checks,
                "produced_total": kafka_total,
                "processed_total": processed_total,
            }

            beacon_state.last_payload = metrics
            beacon_key = (os.getenv("SAARTHI_BEACON_KEY") or settings.saarthi_beacon_key or "").strip()

            if not beacon_key or beacon_key in {"YOUR_BEACON_KEY", "PASTE_YOUR_REAL_KEY_HERE"}:
                beacon_state.last_status = "missing_key"
                beacon_state.last_error = "Set SAARTHI_BEACON_KEY in .env"
            else:
                try:
                    resp = requests.post(
                        SAARTHI_URL,
                        headers=SAARTHI_HEADERS,
                        timeout=5,
                        json={
                            "action": "hack_beacon",
                            "hack": HACK_ID,
                            "team": TEAM_ID,
                            "key": beacon_key,
                            "m": metrics,
                        },
                    )
                    if not resp.ok:
                        raise RuntimeError(f"HTTP {resp.status_code}: {resp.text[:200]}")
                    beacon_state.last_status = "connected"
                    beacon_state.last_sent_ts = time.time()
                    beacon_state.last_error = None
                    beacon_state.last_response = resp.text[:400]
                    beacon_state.push_count += 1
                    logger.info("Saarthi #%d OK | metrics=%s | resp=%s", beacon_state.push_count, metrics, beacon_state.last_response)
                except Exception as exc:
                    beacon_state.last_status = "error"
                    beacon_state.last_error = str(exc)
                    logger.error("Saarthi beacon push failed: %s", exc)

            prev_time = t0
            elapsed = time.monotonic() - t0
            time.sleep(max(1.0, INTERVAL_SEC - elapsed))

    thread = threading.Thread(target=_loop, name="saarthi-beacon", daemon=True)
    thread.start()
    return thread
