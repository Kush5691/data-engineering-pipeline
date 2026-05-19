## System Design Answers

### 1. Scaling to 1 Billion Events/Day

**Current Bottleneck**: Sequential processing (~1K events/sec), single ETL worker

**Scaling Architecture**:

1. **Message Queue Layer** (Kafka/RabbitMQ):
   - Decouple API from ETL
   - Enable horizontal scaling of workers
   - Partition by instrument_id for parallelism

2. **Data Lake** (S3/GCS):
   - Raw data in Parquet format
   - Partition by date/instrument
   - Immutable backup

3. **Stream Processing** (Kafka Streams/Flink):
   - Real-time VWAP aggregation
   - Reduce DB load
   - Pre-computed metrics

4. **Database Optimization**:
   - Time-series DB (TimescaleDB/InfluxDB)
   - Sharding by instrument_id
   - Data warehouse for analytics (Snowflake/BigQuery)

5. **Parallel Workers**:
   - Batch: Spark clusters (nightly aggregations)
   - Real-time: 10-100 ETL workers
   - Estimated throughput: 100K-1M events/sec

### 2. Health Checks & Monitoring

**Multi-Level Health Strategy**:

**Level 1 - Service Health**:
- API: /health endpoint (< 200ms response)
- ETL: Heartbeat log every 60s
- DB: Connection pool checks

**Level 2 - Pipeline Health**:
- Data freshness: Last ingestion < 5 min
- Processing lag: Queue depth < threshold
- Duplicate counts: Monitor for spikes

**Level 3 - Data Quality**:
- Schema validation: > 95% success rate
- Outlier rate: 5-15% (alert if outside)
- VWAP consistency: Verify formula

**Production Monitoring Stack**:

```
Prometheus (Metrics):
- etl_records_processed_total
- etl_records_dropped_total
- etl_execution_time_seconds
- api_fault_injection_rate

Grafana (Dashboards):
- Real-time throughput
- Error rates by type
- Database latency

Alerts:
- ETL heartbeat missing > 5 min
- API error rate > 10%
- DB query latency > 500ms
- Data staleness > 1 hour
```

### 3. Idempotency & Recovery

**Challenge**: Pipeline fails midway through 10GB batch. Must prevent:
- Partial data writes
- Duplicate records
- Data loss
- Orphaned transactions

**Solution: UPSERT Pattern + Checkpointing**

Current implementation uses ON CONFLICT:
```sql
INSERT INTO market_data (instrument_id, price, volume, timestamp, vwap, is_outlier)
VALUES (...)
ON CONFLICT (instrument_id, timestamp) DO NOTHING
```

This enables:
- Exactly-once semantics on replay
- Automatic deduplication
- Safe transaction rollback

**Enhanced Recovery Schema**:
```sql
CREATE TABLE etl_checkpoints (
    id SERIAL PRIMARY KEY,
    batch_id UUID UNIQUE,
    status VARCHAR(20),
    processed_count INT,
    failed_count INT,
    created_at TIMESTAMP
);

CREATE TABLE market_data_staging (
    batch_id UUID,
    instrument_id VARCHAR(50),
    price FLOAT,
    volume FLOAT,
    timestamp TIMESTAMP,
    vwap FLOAT,
    is_outlier BOOLEAN,
    PRIMARY KEY (batch_id, instrument_id, timestamp)
);
```

**Recovery Workflow**:
1. Create checkpoint (pending)
2. Extract to staging table
3. Validate in staging
4. Atomic move to production:
   ```sql
   BEGIN
     INSERT INTO market_data SELECT * FROM staging
     UPDATE checkpoints SET status='completed'
   COMMIT
   ```
5. On failure: entire transaction rolls back
6. On restart: idempotent replay succeeds only for new records

**Benefits**:
- ✓ No partial writes
- ✓ Automatic deduplication
- ✓ Observable recovery state
- ✓ Transaction-safe
