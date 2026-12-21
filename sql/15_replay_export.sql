-- 15_replay_export.sql
-- Hourly cluster activity per partition, for the replay page (exported as CSV).
-- running = started and not yet ended at the top of the hour; queued = submitted, not started.
-- NOTE: this is workload DEMAND. The generator samples queue waits instead of simulating a
-- scheduler, so at peak hours demand exceeds capacity (2,000 cores / 64 GPUs). The replay
-- shows capacity as a line: anything above it is what a real scheduler would have queued.

USE ROLE SLURM_DEV;
USE WAREHOUSE SLURM_WH;
USE SCHEMA SLURM_ANALYTICS.ANALYTICS;

CREATE OR REPLACE TABLE REPLAY_HOURLY AS
WITH hours AS (
    SELECT DATEADD('hour', ROW_NUMBER() OVER (ORDER BY SEQ4()) - 1,
                   '2026-09-01 00:00:00'::TIMESTAMP_NTZ) AS hour_ts
    FROM TABLE(GENERATOR(ROWCOUNT => 2208))          -- 92 days x 24 h
),
parts AS (SELECT DISTINCT partition_name FROM JOBS),
grid  AS (SELECT h.hour_ts, p.partition_name FROM hours h CROSS JOIN parts p),
snapshot AS (                                         -- state at the top of each hour
    SELECT h.hour_ts, j.partition_name,
           COUNT_IF(j.start_time <= h.hour_ts)                                   AS running_jobs,
           COUNT_IF(j.start_time IS NULL OR j.start_time > h.hour_ts)            AS queued_jobs,
           SUM(IFF(j.start_time <= h.hour_ts, j.ncpus, 0))                       AS cores_in_use,
           SUM(IFF(j.start_time <= h.hour_ts, COALESCE(j.gpu_equiv, 0), 0))      AS gpus_in_use
    FROM hours h
    JOIN JOBS j
      ON j.submit_time <= h.hour_ts AND j.end_time > h.hour_ts
    GROUP BY 1, 2
),
submitted AS (
    SELECT DATE_TRUNC('hour', submit_time) AS hour_ts, partition_name, COUNT(*) AS submitted
    FROM JOBS GROUP BY 1, 2
),
finished AS (
    SELECT DATE_TRUNC('hour', end_time) AS hour_ts, partition_name,
           COUNT_IF(state = 'COMPLETED')                                         AS completed,
           COUNT_IF(state IN ('FAILED', 'TIMEOUT', 'OUT_OF_MEMORY', 'NODE_FAIL')) AS failed,
           COUNT_IF(state = 'CANCELLED')                                         AS cancelled
    FROM JOBS GROUP BY 1, 2
)
SELECT g.hour_ts,
       g.partition_name,
       COALESCE(s.running_jobs, 0)            AS running_jobs,
       COALESCE(s.queued_jobs, 0)             AS queued_jobs,
       COALESCE(s.cores_in_use, 0)            AS cores_in_use,
       ROUND(COALESCE(s.gpus_in_use, 0), 3)   AS gpus_in_use,
       COALESCE(u.submitted, 0)               AS submitted,
       COALESCE(f.completed, 0)               AS completed,
       COALESCE(f.failed, 0)                  AS failed,
       COALESCE(f.cancelled, 0)               AS cancelled
FROM grid g
LEFT JOIN snapshot  s USING (hour_ts, partition_name)
LEFT JOIN submitted u USING (hour_ts, partition_name)
LEFT JOIN finished  f USING (hour_ts, partition_name);

-- Check (independent Python numbers): 8832 | 100047 | 100022 | 3766 | 125.1
WITH per_hour AS (
    SELECT hour_ts,
           SUM(IFF(partition_name IN ('cpu', 'debug'), cores_in_use, 0)) AS cpu_cores,
           SUM(IFF(partition_name IN ('gpu', 'mig'),   gpus_in_use,  0)) AS gpus
    FROM REPLAY_HOURLY GROUP BY hour_ts
)
SELECT (SELECT COUNT(*) FROM REPLAY_HOURLY)                                  AS row_count,
       (SELECT SUM(submitted) FROM REPLAY_HOURLY)                            AS submitted,
       (SELECT SUM(completed + failed + cancelled) FROM REPLAY_HOURLY)       AS finished,
       (SELECT MAX(cpu_cores) FROM per_hour)                                 AS peak_cpu_cores,
       (SELECT ROUND(MAX(gpus), 1) FROM per_hour)                            AS peak_gpus;

-- Export: run this, then download the result as CSV -> docs/data/replay_hourly.csv
SELECT * FROM REPLAY_HOURLY ORDER BY hour_ts, partition_name;
