-- 09_validation.sql
-- Cross-checks: Snowflake results vs values computed independently in Python
-- from the same generated file (seed 42, 500k jobs). Both must match.

USE ROLE SLURM_DEV;
USE WAREHOUSE SLURM_WH;
USE SCHEMA SLURM_ANALYTICS.ANALYTICS;

-- Check 1 (also in 08): 500000 | 491297 | 21971 | 0
SELECT
  COUNT(*)                      AS total_jobs,
  COUNT_IF(started)             AS started_jobs,
  COUNT_IF(state = 'CANCELLED') AS cancelled,
  COUNT_IF(job_id IS NULL OR submit_time IS NULL OR elapsed_sec IS NULL) AS parse_failures
FROM JOBS;

-- Check 2: median queue wait (min) -> gpu 153.7 | mig 50.8 | cpu 17.1 | debug 2.3
-- (exact debug median = 135 s = 2.25 min; Python round() gives 2.2 via banker's rounding, Snowflake ROUND gives 2.3 - both correct)
SELECT partition_name,
       ROUND(MEDIAN(queue_wait_min), 1) AS median_wait_min
FROM JOBS
WHERE started
GROUP BY partition_name
ORDER BY median_wait_min DESC;

-- Check 3: % of full-A100 jobs peaking under 10 GB VRAM -> 26.7
SELECT ROUND(100 * COUNT_IF(gpu_mem_used_gb < 10) / COUNT(*), 1) AS pct_full_gpu_jobs_under_10gb
FROM JOBS
WHERE partition_name = 'gpu' AND started;
