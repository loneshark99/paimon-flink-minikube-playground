SET 'execution.target' = 'local';
SET 'execution.runtime-mode' = 'batch';
SET 'sql-client.execution.result-mode' = 'tableau';
SET 'parallelism.default' = '1';
SET 'blob.server.port' = '0';
SET 'rest.port' = '0';

CREATE CATALOG paimon_cat WITH (
  'type' = 'paimon',
  'warehouse' = 'file:///opt/flink/paimon-warehouse'
);
USE CATALOG paimon_cat;
USE hello_db;

-- 1. Latest merged Primary-Key Paimon table
SELECT greeting_id, message, event_count, last_seen
FROM greetings
ORDER BY greeting_id;

-- 2. Paimon ACID snapshot history
SELECT snapshot_id, schema_id, commit_kind, total_record_count, delta_record_count
FROM greetings$snapshots
ORDER BY snapshot_id;

-- 3. Time-travel query back to Snapshot 1
SELECT greeting_id, message, event_count
FROM greetings /*+ OPTIONS('scan.snapshot-id'='1') */
ORDER BY greeting_id;
