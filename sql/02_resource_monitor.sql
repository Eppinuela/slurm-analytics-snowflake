-- 02_resource_monitor.sql
-- Hard credit cap on warehouse compute for the whole trial.
-- NOTE: resource monitors cover WAREHOUSES ONLY. Cortex/AI and other
-- serverless features are billed separately and are not capped here.

USE ROLE ACCOUNTADMIN;

-- 2a. Create the monitor: 20 credits total (~20 hrs of X-Small), never resets.
CREATE RESOURCE MONITOR IF NOT EXISTS SLURM_RM
  WITH CREDIT_QUOTA = 20
  FREQUENCY = NEVER
  START_TIMESTAMP = IMMEDIATELY
  TRIGGERS
    ON 50 PERCENT DO NOTIFY
    ON 80 PERCENT DO NOTIFY
    ON 100 PERCENT DO SUSPEND            -- let running queries finish
    ON 110 PERCENT DO SUSPEND_IMMEDIATE; -- backstop: cancel running queries

-- Check: SLURM_RM -> credit_quota 20, used_credits 0, frequency NEVER
SHOW RESOURCE MONITORS;

-- 2b. Attach it to both warehouses (COMPUTE_WH is the trial default;
-- attaching it means accidental use counts against the same budget).
ALTER WAREHOUSE SLURM_WH   SET RESOURCE_MONITOR = SLURM_RM;
ALTER WAREHOUSE COMPUTE_WH SET RESOURCE_MONITOR = SLURM_RM;

-- Check: resource_monitor column = SLURM_RM for both warehouses
SHOW WAREHOUSES;

-- If the quota is ever hit, warehouses stay suspended until you raise it:
-- ALTER RESOURCE MONITOR SLURM_RM SET CREDIT_QUOTA = 30;
