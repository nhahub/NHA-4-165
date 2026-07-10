Task 4 — Airflow Batch Pipeline

1. Start containers:
docker compose -f docker-compose-task4.yml up -d

2. Open Airflow:
http://localhost:8081

3. Trigger:
noaa_batch_pipeline

Outputs:
- data/raw
- data/processed
- data/db/environmental.db
- SQLite table: batch_stats