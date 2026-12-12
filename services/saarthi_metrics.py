"""Collect real QuickCart runtime metrics for the Saarthi hackathon grader.

Rates are derived from monotonic deltas of Redis counters over the beacon
sampling interval. No target values are fabricated or filled from config.
"""
import json
import math
import os
import time
from pathlib import Path

from kafka import KafkaConsumer

from services.config import settings
from services.redis_client import get_redis


PARTITION_TOPICS = (
    "order_event",
    "inventory_event",
    "rider_location",
    "order_status",
    "quickcart_alerts",
)

# Redis commandstats exposes command invocations, not the number of writes
# inside Lua scripts. EVAL/EVALSHA are counted once per script invocation.
WRITE_COMMANDS = frozenset({
    "append", "bitop", "copy", "decr", "decrby", "del", "expire",
    "expireat", "getdel", "getex", "hdel", "hincrby", "hincrbyfloat",
    "hmset", "hset", "hsetnx", "incr", "incrby", "lmove", "lmpop",
    "lpop", "lpush", "lpushx", "lrem", "lset", "ltrim", "mset",
    "msetnx", "persist", "pexpire", "pexpireat", "rename", "renamenx",
    "restore", "rpop", "rpoplpush", "rpush", "rpushx", "sadd",
    "sdiffstore", "set", "setex", "setnx", "sinterstore", "smove",
    "spop", "srem", "sunionstore", "unlink", "xack", "xadd", "xclaim",
    "xdel", "xgroup", "xtrim", "zadd", "zincrby", "zinterstore",
    "zpopmax", "zpopmin", "zrem", "zremrangebyrank",
    "zremrangebyscore", "zunionstore", "geoadd", "publish", "eval",
    "evalsha",
})


def percentile(values, quantile=0.95):
    """Return a nearest-rank percentile from a finite numeric sample."""
    clean = sorted(float(value) for value in values if value is not None)
    if not clean:
        return 0.0
    index = max(0, min(len(clean) - 1, math.ceil(quantile * len(clean)) - 1))
    return round(clean[index], 3)


def counter_rate(current, previous, elapsed_seconds):
    """Calculate a non-negative counter rate; first sample is deliberately 0."""
    if previous is None or elapsed_seconds <= 0:
        return 0.0
    delta = max(0, int(current) - int(previous))
    return round(delta / elapsed_seconds, 2)


def read_batch_metrics(data_lake_dir):
    path = Path(data_lake_dir) / "gold" / "_quickcart_batch_metrics.json"
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError):
        payload = {}

    bronze = payload.get("bronze") or {}
    historical = payload.get("historical") or {}
    live = payload.get("live") or {}
    return {
        "gold_rows": int(historical.get("gold_rows", 0)) + int(live.get("gold_rows", 0)),
        "dq_checks": (
            int(bronze.get("dq_checks_passed", 0))
            + int(historical.get("dq_checks_passed", 0))
            + int(live.get("dq_checks_passed", 0))
        ),
    }


class SaarthiMetricsCollector:
    """Sample Redis, Kafka metadata and batch-output metrics."""

    def __init__(self, redis_client=None, data_lake_dir=None):
        self.redis = redis_client or get_redis()
        self.data_lake_dir = data_lake_dir or os.getenv("DATA_LAKE_DIR", settings.data_lake_dir)
        self.previous_counters = None
        self.previous_write_calls = None
        self.previous_sample_at = None
        self.partition_count = 0
        self.partition_checked_at = 0.0

    def _integer(self, key):
        value = self.redis.get(key)
        return int(value or 0)

    def _partitions(self, now):
        if now - self.partition_checked_at < 60:
            return self.partition_count

        consumer = None
        try:
            consumer = KafkaConsumer(
                bootstrap_servers=settings.kafka_servers,
                enable_auto_commit=False,
                request_timeout_ms=10000,
                api_version_auto_timeout_ms=10000,
            )
            counts = []
            for topic in PARTITION_TOPICS:
                partitions = consumer.partitions_for_topic(topic)
                if not partitions:
                    self.partition_count = 0
                    return 0
                counts.append(len(partitions))
            # The grader asks for at least three partitions per topic. Reporting
            # the minimum across required topics is conservative and verifiable.
            self.partition_count = min(counts) if counts else 0
        except Exception as exc:
            print(f"Saarthi partition metadata unavailable: {type(exc).__name__}", flush=True)
            self.partition_count = 0
        finally:
            if consumer is not None:
                consumer.close(autocommit=False)
        self.partition_checked_at = now
        return self.partition_count

    def _redis_write_calls(self):
        try:
            stats = self.redis.info("commandstats")
        except Exception:
            return 0
        total = 0
        for command_key, data in stats.items():
            command = command_key.removeprefix("cmdstat_")
            if command in WRITE_COMMANDS and isinstance(data, dict):
                total += int(data.get("calls", 0))
        return total

    def _p95_list(self, key):
        return percentile(self.redis.lrange(key, 0, 499), 0.95)

    def collect(self):
        monotonic_now = time.monotonic()
        counters = {
            "simulator": self._integer("qc:telemetry:simulator_produced_total"),
            "produced": self._integer("qc:telemetry:produced_total"),
            "stream": self._integer("qc:telemetry:stream_processed_total"),
            "processed": self._integer("qc:telemetry:processed_total"),
            "ai": self._integer("qc:telemetry:ai_scored_total"),
        }
        write_calls = self._redis_write_calls()
        elapsed = (
            monotonic_now - self.previous_sample_at
            if self.previous_sample_at is not None else 0.0
        )
        previous = self.previous_counters or {}

        metrics = {
            "sim_eps": counter_rate(counters["simulator"], previous.get("simulator"), elapsed),
            "kafka_eps": counter_rate(counters["produced"], previous.get("produced"), elapsed),
            "partitions": self._partitions(monotonic_now),
            "stream_eps": counter_rate(counters["stream"], previous.get("stream"), elapsed),
            "lag": self._integer("qc:metrics:consumer_lag"),
            "hot_writes_ps": counter_rate(write_calls, self.previous_write_calls, elapsed),
            "ai_scored_ps": counter_rate(counters["ai"], previous.get("ai"), elapsed),
            "ai_p95_ms": self._p95_list("qc:metrics:ai_scoring_ms"),
            "e2e_p95_ms": self._p95_list("qc:metrics:e2e_hotstore_p95_ms"),
            "ws_clients": int(self.redis.scard("qc:telemetry:ws_clients")),
            **read_batch_metrics(self.data_lake_dir),
            "produced_total": counters["produced"],
            "processed_total": counters["processed"],
        }

        self.previous_counters = counters
        self.previous_write_calls = write_calls
        self.previous_sample_at = monotonic_now
        return metrics

    def close(self):
        close = getattr(self.redis, "close", None)
        if close:
            close()
