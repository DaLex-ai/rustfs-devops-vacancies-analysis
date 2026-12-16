# Lab 7 — Streaming processing
Variant 11: DevOps. The input is hw6.silver in the existing SQLite / RustFS Iceberg catalog. Kafka uses an isolated Compose project and port 19092. Regex backend (rules.py) is chosen due to low available RAM; every classification waits 1.5 s.

## Windows reproduction (PowerShell)
Run from repository root with Python 3.11 and the existing lab6 catalog and RustFS running:
```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r lab7/requirements.txt
docker compose -p lab7 -f lab7/compose.yaml up -d
.\.venv\Scripts\python.exe -X utf8 -m pytest lab7 -q
.\.venv\Scripts\python.exe -X utf8 lab7/pipeline.py select
.\.venv\Scripts\python.exe -X utf8 lab7/run.py
```
Use a fresh isolated Kafka instance and an empty answers table for a fresh experiment; do not delete existing lab6 tables or the submitted answers table. To verify an existing run:
```powershell
.\.venv\Scripts\python.exe -X utf8 lab7/pipeline.py verify
docker exec lab7-kafka-1 kafka-consumer-groups --bootstrap-server localhost:19092 --describe --group lab7-decision
```
JSON schemas specify both message contracts. Producer waits for broker acknowledgement; decision commits the input offset only after confirmed answer publication. Sink batches up to 25 messages, appends unseen IDs and commits only after successful Iceberg append. A single sink writer is assumed. Delivery is at-least-once with deduplication, not a distributed exactly-once transaction.

The initial run used individual appends; the sink was restarted with microbatch writing on the same group due to high per-commit latency. The decision interruption is separately demonstrated by logs. Results contain the actual export, metrics and logs.
