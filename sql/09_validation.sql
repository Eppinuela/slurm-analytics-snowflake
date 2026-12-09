-- 09_validation.sql
-- Cross-checks: Snowflake results vs values computed independently in Python
-- from the same generated file (seed 42, ~100k jobs, 2,000 cores / 64 GPUs). Both must match.

USE ROLE SLURM_DEV;
USE WAREHOUSE SLURM_WH;
USE SCHEMA SLURM_ANALYTICS.ANALYTICS;

-- Check 1 (also in 08): 100047 | 98369 | 4418 | 0
SELECT
  COUNT(*)                      AS total_jobs,
  COUNT_IF(started)             AS started_jobs,
  COUNT_IF(state = 'CANCELLED') AS cancelled,
  COUNT_IF(job_id IS NULL OR submit_time IS NULL OR elapsed_sec IS NULL) AS parse_failures
FROM JOBS;

-- Check 2: median queue wait (min) -> gpu 151.7 | mig 51.4 | cpu 17.1 | debug 2.3
-- (watch for .x5 rounding edges: Python round() uses banker's rounding, Snowflake ROUND rounds half up)
SELECT partition_name,
       ROUND(MEDIAN(queue_wait_min), 1) AS median_wait_min
FROM JOBS
WHERE started
GROUP BY partition_name
ORDER BY median_wait_min DESC;

-- Check 3: % of full-A100 jobs peaking under 10 GB VRAM -> 28.1
SELECT ROUND(100 * COUNT_IF(gpu_mem_used_gb < 10) / COUNT(*), 1) AS pct_full_gpu_jobs_under_10gb
FROM JOBS
WHERE partition_name = 'gpu' AND started;

-- Check 4: cluster-sized totals -> cpu_hours ~4,240,220 | gpu_hours ~97,998 (64 GPUs @ 70%)
SELECT ROUND(SUM(cpu_hours)) AS cpu_hours,
       ROUND(SUM(gpu_hours)) AS gpu_hours
FROM JOBS;
