# Dockerized MySQL CDC Pipeline: Debezium + Kafka + Flink SQL + PostgreSQL

This repository is a runnable interview project that implements:

```text
MySQL 8.4
  -> row-based binary log
  -> Debezium MySQL source connector on Kafka Connect
  -> Kafka topics
  -> Flink SQL changelog processing
  -> PostgreSQL exact-replica and validated-current tables
  -> raw event archive, parsed event audit, rejects, and reconciliation checks
```

## What runs where

### Local project

Every service runs as a separate Docker container on the same Docker Desktop
network:

| Service | Container | Port | Responsibility |
|---|---|---:|---|
| MySQL | `cdc-mysql` | 3306 | Source OLTP tables and binlog |
| Kafka | `cdc-kafka` | 9092 | Durable CDC event log |
| Kafka Connect + Debezium | `cdc-connect` | 8083 | Reads MySQL binlog and produces Kafka events |
| Flink JobManager | `cdc-flink-jobmanager` | 8081 | Coordinates the streaming job and checkpoints |
| Flink TaskManager | `cdc-flink-taskmanager` | internal | Executes Kafka reads, validation, and JDBC writes |
| PostgreSQL | `cdc-postgres` | 5432 | Current replica, raw archive, parsed audit, rejects |

Docker is the local deployment mechanism. It is not the production design.
See `docs/PRODUCTION_ARCHITECTURE.md` for AWS and Kubernetes placement.

## First run on Windows PowerShell

From the repository root:

```powershell
Copy-Item .env.example .env
docker compose build
docker compose up -d mysql postgres kafka kafka-init connect flink-jobmanager flink-taskmanager

python -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt

python scripts/register_connector.py

docker compose run --rm flink-sql `
  bin/sql-client.sh -f /opt/flink/sql/cdc_pipeline.sql
```

The final SQL command submits a long-running streaming job. Open the Flink UI:

```text
http://localhost:8081
```

## Confirm connector status

```powershell
Invoke-RestMethod `
  http://localhost:8083/connectors/mysql-shop-connector/status |
  ConvertTo-Json -Depth 10
```

Expected connector and task state: `RUNNING`.

## Generate changes

Open MySQL:

```powershell
docker exec -it cdc-mysql mysql -uappuser -papppw shop
```

Then run the statements in `scripts/test_changes.sql`, or execute:

```powershell
Get-Content scripts/test_changes.sql |
  docker exec -i cdc-mysql mysql -uroot -prootpw
```

## Validate source against target

```powershell
python scripts/validate.py
```

The validator waits for eventual convergence, compares business columns
row-by-row, records a reconciliation result in PostgreSQL, and returns a
non-zero exit code if the exact current-state replica does not match MySQL.

## Simulate a spike

```powershell
python scripts/generate_spike.py --count 10000 --batch-size 500
python scripts/validate.py
```

Watch:

```powershell
docker exec cdc-kafka /kafka/bin/kafka-consumer-groups.sh `
  --bootstrap-server kafka:9092 `
  --describe --group flink-orders-current-v1
```

Also inspect Flink backpressure, busy time, records in/out, and checkpoint
duration at `http://localhost:8081`.

## Inspect PostgreSQL

```powershell
docker exec -it cdc-postgres psql -U postgres -d analytics
```

Useful queries:

```sql
SELECT * FROM orders_current ORDER BY order_id;
SELECT * FROM orders_valid_current ORDER BY order_id;
SELECT * FROM cdc_raw_events ORDER BY inserted_at DESC LIMIT 20;
SELECT * FROM cdc_rejects ORDER BY rejected_at DESC;
SELECT * FROM cdc_event_audit ORDER BY inserted_at DESC LIMIT 50;
SELECT * FROM pipeline_reconciliation ORDER BY checked_at DESC;
```

## Restart and replay tests

Restart only Kafka Connect:

```powershell
docker restart cdc-connect
```

Restart a failed connector task:

```powershell
Invoke-RestMethod -Method Post `
  http://localhost:8083/connectors/mysql-shop-connector/restart?includeTasks=true&onlyFailed=true
```

Stop the Flink job with a savepoint from the SQL Client:

```sql
SHOW JOBS;
SET 'execution.checkpointing.savepoint-dir' = 'file:///savepoints';
STOP JOB '<job-id>' WITH SAVEPOINT;
```

Do not delete Kafka Connect offsets or the Debezium schema-history topic as a
normal retry method. Those are recovery operations with data-loss risk.

## Clean shutdown

```powershell
docker compose down
```

Volumes remain. To intentionally destroy all state:

```powershell
docker compose down -v
```

## Important delivery-semantics statement

The project uses Flink checkpoints and primary-key JDBC upserts. The PostgreSQL
current-state tables are idempotent: replaying a change for the same primary key
does not create duplicate current rows. The raw-event and parsed-audit tables also use a deterministic
event ID based on Kafka topic, partition, and offset.

Do not claim that the complete Kafka-to-PostgreSQL path is transactionally
exactly-once. The JDBC sink can replay records after a failure. The design
achieves an effectively-once current state through idempotent upserts and an
idempotent audit key.
