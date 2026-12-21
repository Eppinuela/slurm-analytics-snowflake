-- 13_semantic_view.sql
-- Semantic layer for Cortex Analyst: tells the LLM what the JOBS columns MEAN.
--   FACTS      = per-job numbers (wait, hours, efficiency)
--   DIMENSIONS = things to group/filter by (account, partition, state, date)
--   METRICS    = aggregates people ask about (median wait, GPU-hours, timeout rate)
-- Names differ from the underlying columns on purpose (no self-references).
-- Clause order matters: TABLES, FACTS, DIMENSIONS, METRICS, COMMENT, AI_SQL_GENERATION.
-- v2 (after baseline eval): gpu_kind comment lists exact values (Analyst had guessed
--     'A100 80GB' instead of 'A100 80GB (full)'); new mig_slice dimension for MIG questions.

USE ROLE ACCOUNTADMIN;
-- Cortex Analyst access for the project role (no-op if already granted)
GRANT DATABASE ROLE SNOWFLAKE.CORTEX_ANALYST_USER TO ROLE SLURM_DEV;

USE ROLE SLURM_DEV;
USE WAREHOUSE SLURM_WH;
USE SCHEMA SLURM_ANALYTICS.ANALYTICS;

CREATE OR REPLACE SEMANTIC VIEW SLURM_JOBS_SV

  TABLES (
    jobs AS SLURM_ANALYTICS.ANALYTICS.JOBS
      PRIMARY KEY (job_id)
      WITH SYNONYMS ('slurm jobs', 'hpc jobs', 'sacct records', 'cluster jobs')
      COMMENT = 'One row per Slurm job on a 2,000-core / 64x A100 80GB cluster (synthetic data)'
  )

  FACTS (
    jobs.wait_minutes      AS queue_wait_min
      COMMENT = 'Minutes between submit and start. NULL if the job never started',
    jobs.run_hours         AS elapsed_sec / 3600
      COMMENT = 'Wall-clock run time in hours',
    jobs.core_hours        AS cpu_hours
      COMMENT = 'Reserved CPU core-hours (run time x cores requested)',
    jobs.used_core_hours   AS total_cpu_sec / 3600
      COMMENT = 'CPU core-hours actually used',
    jobs.gpu_equiv_hours   AS gpu_hours
      COMMENT = 'GPU-hours in A100 equivalents. A MIG slice counts as a fraction (3g.40gb = 3/7 of a GPU)',
    jobs.requested_cores   AS ncpus
      COMMENT = 'CPU cores requested',
    jobs.peak_gpu_mem_gb   AS gpu_mem_used_gb
      COMMENT = 'Peak GPU memory used (GB). NULL for CPU-only jobs',
    jobs.gpu_mem_fraction  AS gpu_mem_efficiency
      COMMENT = 'Peak GPU memory used / GPU memory available (0-1)',
    jobs.gpu_utilization   AS gpu_util_pct
      COMMENT = 'Peak GPU utilization percent',
    jobs.mem_fraction      AS mem_efficiency
      COMMENT = 'Peak RAM used / RAM requested (0-1)'
  )

  DIMENSIONS (
    jobs.slurm_user        AS user_name
      WITH SYNONYMS ('user', 'researcher', 'username')
      COMMENT = 'Slurm user (synthetic, e.g. user042)',
    jobs.slurm_account     AS account
      WITH SYNONYMS ('project', 'group', 'allocation', 'lab')
      COMMENT = 'Slurm account / project the job was charged to',
    jobs.slurm_partition   AS partition_name
      WITH SYNONYMS ('partition', 'queue')
      COMMENT = 'debug, cpu, mig (MIG GPU slices) or gpu (full A100 80GB)',
    jobs.slurm_qos         AS qos
      COMMENT = 'Quality of service: normal, long, debug, gpu_priority',
    jobs.job_state         AS state
      WITH SYNONYMS ('status', 'outcome', 'end state')
      COMMENT = 'COMPLETED, FAILED, TIMEOUT, CANCELLED, OUT_OF_MEMORY or NODE_FAIL',
    jobs.gpu_kind          AS gpu_type
      WITH SYNONYMS ('gpu type', 'gpu kind')
      COMMENT = 'Exact values: ''A100 80GB (full)'', ''MIG 1g.10gb'', ''MIG 2g.20gb'', ''MIG 3g.40gb'', ''MIG 4g.40gb''. NULL for CPU-only jobs. Filter MIG jobs with gpu_kind LIKE ''MIG%'' or use mig_slice',
    jobs.mig_slice         AS mig_profile
      WITH SYNONYMS ('mig profile', 'mig slice', 'mig partition size', 'slice')
      COMMENT = 'MIG profile only: ''1g.10gb'', ''2g.20gb'', ''3g.40gb'' or ''4g.40gb''. NULL for full-A100 and CPU jobs',
    jobs.submit_day        AS submit_date
      WITH SYNONYMS ('date', 'day')
      COMMENT = 'Date the job was submitted',
    jobs.submit_month      AS DATE_TRUNC('month', submit_time)
      WITH SYNONYMS ('month')
      COMMENT = 'Month the job was submitted (first day of month)',
    jobs.submit_hour_of_day AS submit_hour
      COMMENT = 'Hour of day (0-23) the job was submitted',
    jobs.submit_weekday    AS submit_dow
      COMMENT = 'Day of week the job was submitted (Mon, Tue, ...)',
    jobs.did_start         AS started
      COMMENT = 'TRUE if the job started running; FALSE if cancelled while pending'
  )

  METRICS (
    jobs.job_count            AS COUNT(jobs.job_id)
      WITH SYNONYMS ('number of jobs', 'jobs')
      COMMENT = 'Number of jobs',
    jobs.median_wait_minutes  AS MEDIAN(jobs.wait_minutes)
      WITH SYNONYMS ('typical wait', 'median queue time')
      COMMENT = 'Median queue wait in minutes (started jobs only)',
    jobs.p90_wait_minutes     AS APPROX_PERCENTILE(jobs.wait_minutes, 0.9)
      COMMENT = '90th percentile queue wait in minutes',
    jobs.total_core_hours     AS SUM(jobs.core_hours)
      COMMENT = 'Total reserved CPU core-hours',
    jobs.total_gpu_hours      AS SUM(jobs.gpu_equiv_hours)
      WITH SYNONYMS ('gpu usage', 'gpu hours')
      COMMENT = 'Total GPU-hours in A100 equivalents',
    jobs.wasted_core_hours    AS SUM(jobs.core_hours) - SUM(jobs.used_core_hours)
      WITH SYNONYMS ('idle cpu', 'cpu waste')
      COMMENT = 'Reserved but unused CPU core-hours',
    jobs.cpu_efficiency       AS DIV0NULL(SUM(jobs.used_core_hours), SUM(jobs.core_hours))
      COMMENT = 'Used / reserved CPU core-hours (0-1), weighted by hours',
    jobs.avg_gpu_mem_fraction AS AVG(jobs.gpu_mem_fraction)
      COMMENT = 'Average share of available GPU memory actually used (0-1)',
    jobs.timeout_rate_pct     AS 100 * COUNT_IF(jobs.job_state = 'TIMEOUT') / COUNT(jobs.job_id)
      COMMENT = 'Percent of jobs that hit their time limit',
    jobs.oom_rate_pct         AS 100 * COUNT_IF(jobs.job_state = 'OUT_OF_MEMORY') / COUNT(jobs.job_id)
      COMMENT = 'Percent of jobs killed for running out of memory',
    jobs.not_completed_pct    AS 100 * COUNT_IF(jobs.job_state <> 'COMPLETED') / COUNT(jobs.job_id)
      WITH SYNONYMS ('failure rate')
      COMMENT = 'Percent of jobs that did not end COMPLETED'
  )

  COMMENT = 'Synthetic Slurm job accounting (sacct) for HPC usage analytics'

  AI_SQL_GENERATION 'This is synthetic Slurm accounting data. "GPU jobs" means the gpu partition (full A100s) unless the user mentions MIG. Queue wait only exists for jobs that started. Report hours as whole numbers and percentages with one decimal.';

-- Check 1: the semantic view exists
SHOW SEMANTIC VIEWS IN SCHEMA SLURM_ANALYTICS.ANALYTICS;

-- Check 2: query it directly (no AI, no AI credits) and compare with 09_validation.sql
--   expect median wait: gpu ~151.7 | mig ~51.4 | cpu ~17.1 | debug ~2.3
SELECT * FROM SEMANTIC_VIEW(
    SLURM_ANALYTICS.ANALYTICS.SLURM_JOBS_SV
    DIMENSIONS jobs.slurm_partition
    METRICS jobs.median_wait_minutes, jobs.job_count
)
ORDER BY median_wait_minutes DESC;
