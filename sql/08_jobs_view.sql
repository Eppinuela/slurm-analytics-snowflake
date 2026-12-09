-- 08_jobs_view.sql
-- ANALYTICS.JOBS: cleaned, typed jobs + seff-style metrics, computed on the fly from RAW.
-- parsed  = text -> real types (timestamps, seconds, GB, GPU count, MIG profile)
-- derived = queue wait, GPU capacity/type, GPU-equivalents (MIG slice = g/7 of a GPU)
-- final   = efficiency ratios, CPU/GPU-hours, calendar fields

USE ROLE SLURM_DEV;
USE WAREHOUSE SLURM_WH;
USE SCHEMA SLURM_ANALYTICS.ANALYTICS;

CREATE OR REPLACE VIEW JOBS
  COMMENT = 'Cleaned, typed sacct jobs with seff-style efficiency metrics'
AS
WITH parsed AS (
  SELECT
    TRY_TO_NUMBER(JOB_ID)                                       AS job_id,
    USER_NAME                                                   AS user_name,
    ACCOUNT                                                     AS account,
    PARTITION_NAME                                              AS partition_name,
    QOS                                                         AS qos,
    TRY_TO_TIMESTAMP_NTZ(SUBMIT_TS, 'YYYY-MM-DD"T"HH24:MI:SS')  AS submit_time,
    TRY_TO_TIMESTAMP_NTZ(START_TS,  'YYYY-MM-DD"T"HH24:MI:SS')  AS start_time,   -- 'None' -> NULL
    TRY_TO_TIMESTAMP_NTZ(END_TS,    'YYYY-MM-DD"T"HH24:MI:SS')  AS end_time,
    DURATION_TO_SEC(ELAPSED)                                    AS elapsed_sec,
    DURATION_TO_SEC(TIMELIMIT)                                  AS timelimit_sec,
    TRY_TO_NUMBER(NNODES)                                       AS nnodes,
    TRY_TO_NUMBER(NCPUS)                                        AS ncpus,
    MEM_TO_GB(REQ_MEM)                                          AS req_mem_gb,
    SPLIT_PART(STATE, ' ', 1)                                   AS state,        -- 'CANCELLED by 123' -> 'CANCELLED'
    TRY_TO_NUMBER(SPLIT_PART(EXIT_CODE, ':', 1))                AS exit_code,
    TRY_TO_NUMBER(SPLIT_PART(EXIT_CODE, ':', 2))                AS exit_signal,
    DURATION_TO_SEC(TOTAL_CPU)                                  AS total_cpu_sec,
    MEM_TO_GB(MAX_RSS)                                          AS max_rss_gb,
    COALESCE(TRY_TO_NUMBER(REGEXP_SUBSTR(ALLOC_TRES, 'gres/gpu=([0-9]+)', 1, 1, 'e', 1)), 0) AS gpus,
    REGEXP_SUBSTR(ALLOC_TRES, 'gres/gpu:([0-9]g[.][0-9]+gb)=', 1, 1, 'e', 1)               AS mig_profile,
    MEM_TO_GB(REGEXP_SUBSTR(TRES_USAGE_IN_MAX, 'gres/gpumem=([0-9]+[KMGT])', 1, 1, 'e', 1)) AS gpu_mem_used_gb,
    TRY_TO_NUMBER(REGEXP_SUBSTR(TRES_USAGE_IN_MAX, 'gres/gpuutil=([0-9]+)', 1, 1, 'e', 1))   AS gpu_util_pct
  FROM SLURM_ANALYTICS.RAW.SACCT_JOBS
),
derived AS (
  SELECT
    *,
    start_time IS NOT NULL                                      AS started,
    DATEDIFF('second', submit_time, start_time)                 AS queue_wait_sec,
    CASE
      WHEN mig_profile IS NOT NULL
        THEN TRY_TO_NUMBER(REGEXP_SUBSTR(mig_profile, '[.]([0-9]+)gb', 1, 1, 'e', 1))
      WHEN gpus > 0 THEN 80
    END                                                         AS gpu_mem_capacity_gb,
    CASE
      WHEN mig_profile IS NOT NULL THEN 'MIG ' || mig_profile
      WHEN gpus > 0 THEN 'A100 80GB (full)'
    END                                                         AS gpu_type,
    -- GPU-equivalents: a MIG slice is a fraction of an A100 (3g.40gb = 3/7)
    CASE
      WHEN mig_profile IS NOT NULL THEN TRY_TO_NUMBER(LEFT(mig_profile, 1)) / 7
      ELSE gpus
    END                                                         AS gpu_equiv
  FROM parsed
)
SELECT
  *,
  queue_wait_sec / 60                                           AS queue_wait_min,
  DIV0NULL(elapsed_sec, timelimit_sec)                          AS time_used_ratio,
  IFF(elapsed_sec > 0, DIV0NULL(total_cpu_sec, elapsed_sec * ncpus), NULL) AS cpu_efficiency,
  DIV0NULL(max_rss_gb, req_mem_gb)                              AS mem_efficiency,
  DIV0NULL(gpu_mem_used_gb, gpu_mem_capacity_gb)                AS gpu_mem_efficiency,
  elapsed_sec * ncpus / 3600                                    AS cpu_hours,
  elapsed_sec * gpu_equiv / 3600                                AS gpu_hours,   -- GPU-equivalent hours
  submit_time::DATE                                             AS submit_date,
  HOUR(submit_time)                                             AS submit_hour,
  DAYNAME(submit_time)                                          AS submit_dow
FROM derived;

-- Check: 100047 | 98369 | 4418 | 0
SELECT
  COUNT(*)                      AS total_jobs,
  COUNT_IF(started)             AS started_jobs,
  COUNT_IF(state = 'CANCELLED') AS cancelled,
  COUNT_IF(job_id IS NULL OR submit_time IS NULL OR elapsed_sec IS NULL) AS parse_failures
FROM JOBS;
