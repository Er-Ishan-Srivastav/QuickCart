# QuickCart Cloud — System Architecture (Team 5)

**C-DAC PGCP-BDA Real-Time Big Data Hackathon · Branch `develop`**

![QuickCart Cloud 7-Layer Architecture](architecture_diagram.png)

## End-to-End 7-Layer Data Flow

```mermaid
flowchart LR
    subgraph L1["1. SIMULATOR & WORKFLOW STUDIO"]
        SIM["quickcart_simulator.py<br/>Orders · Riders · Restocks"]
        LOAD["run_load_benchmark.py<br/>4 Workers · 5,589.8 eps"]
        CHAOS["workflow_simulator.py<br/>5-Stage Choreography & Climate Gate"]
    end

    subgraph L2["2. API & ATOMIC HOT STATE"]
        API["FastAPI (:8000)<br/>OrderService · FBT Engine · Climate Gate"]
        REDIS[("Redis 7.4<br/>Atomic Lua Reserve · Geo Riders<br/>Outbox qc:outbox · FBT Index")]
        OUTBOX["outbox_publisher.py<br/>Ack-Before-XACK"]
    end

    subgraph L3["3. INGESTION (KAFKA KRAFT)"]
        KAFKA[["3-Broker Kafka 3.9.2 KRaft<br/>RF=3 · min.ISR=2 · 5 Topics (45p)<br/>order_event · inventory_event · rider_location<br/>order_status · quickcart_alerts"]]
    end

    subgraph L4["4. STREAM ETL & INLINE AI"]
        CONS["operational_consumer.py<br/>Event-ID Dedupe · DLQ"]
        AI["ai_stream_scorer.py + eta.py<br/>HistGradientBoostingRegressor<br/>p95 < 200 ms"]
        SPARKB["PySpark 3.5.3<br/>bronze_stream.py"]
        SPARKA["PySpark 3.5.3<br/>quickcart_aggregations.py<br/>5m Watermark Windows"]
    end

    subgraph L5["5. BATCH MEDALLION LAKEHOUSE"]
        BRONZE[("Bronze Parquet<br/>1,552,635+ Live Events")]
        SILVER[("Silver Parquet<br/>34.56M Hourly · 1.44M Daily")]
        GOLD[("Gold Parquet + JSONL<br/>24k Profiles · 24k Forecasts<br/>FBT Rules · 13/13 DQ")]
    end

    subgraph L6["6. FRONTEND & TELEMETRY"]
        UI["React 18 + Vite SaaS OS (:5173)<br/>6 Workspaces · WS /ws/v1/quickcart<br/>12.5 ms Steady-State p95"]
        SAARTHI(("Saarthi Grader<br/>10s Live Beacon"))
    end

    SIM --> API
    CHAOS --> API
    SIM --> KAFKA
    LOAD --> KAFKA
    API <--> REDIS
    REDIS --> OUTBOX --> KAFKA
    KAFKA --> CONS --> REDIS
    KAFKA --> AI --> REDIS
    KAFKA --> SPARKB --> BRONZE
    KAFKA --> SPARKA --> REDIS
    BRONZE --> SILVER --> GOLD
    GOLD --> REDIS
    REDIS -- "Pub/Sub qc:events" --> API
    API -- "WebSocket Push" --> UI
    API -- "saarthi_beacon.py" --> SAARTHI
```

## Key Architecture & Engineering Decisions

| Layer | Technology | Core Design Choice | Verified Proof |
| :--- | :--- | :--- | :--- |
| **Atomic Consistency** | Redis 7.4 Lua | Whole-basket reservation (`RESERVE_LUA`) & lifecycle transitions (`TRANSITION_LUA`) | `0` stock invariant violations across `24,000` store-SKU pairs |
| **Reliable Delivery** | Transactional Outbox | API writes state + `qc:outbox` atomically; `XACK` only after Kafka `acks=all` | `0` DLQ events; `event_id` deduplication downstream |
| **High-Availability Bus** | 3-Broker Kafka 3.9.2 KRaft | `RF=3`, `min.insync.replicas=2`, 12 partitions on high-volume topics | `FAILOVER-AE19D931`: `200/200` intact with `kafka2` stopped |
| **Scale & Throughput** | 4-Worker Idempotent Load + Cached Spark | Pre-built templates (`acks=all`, `max_in_flight=1`) + `batch_df.persist()` | `5,589.83` avg eps x `621.36s` (`0` failures) |
| **AI & Stretch Goal (+5)** | HGB Regressor + Co-Occurrence Rules | Inline + streaming ETA (`<200ms` p95); honest baseline demand; FBT lift engine | `2,000` FBT SKUs indexed; `17/17` `pytest`; `13/13` DQ |
| **Zero-Refresh UI** | React 18 + FastAPI WebSocket | Non-blocking Redis Pub/Sub -> WS drain (`12.5 ms` p95), 6 SaaS workspaces | Connected live to Saarthi 10s telemetry beacon |
