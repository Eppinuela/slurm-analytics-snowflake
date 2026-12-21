-- 12_cost_audit.sql
-- Where did the credits go? (needs ACCOUNTADMIN: billing views are admin-only)
-- Lesson learned: the first Streamlit attempt (created in the Workspaces UI) defaulted
-- to the CONTAINER runtime on SYSTEM_COMPUTE_POOL_CPU. Its Snowflake-managed service
-- kept a node running (~0.1 credits/hour) for days, outside the warehouse resource
-- monitor. It used more credits than all intentional work combined.
-- Fix: suspend the pool; deploy apps on the WAREHOUSE runtime via SQL (10_streamlit.sql).

USE ROLE ACCOUNTADMIN;
USE WAREHOUSE SLURM_WH;

-- 1. Credits by service type and name, last 30 days (ACCOUNT_USAGE lags up to a few hours)
SELECT service_type, name, ROUND(SUM(credits_used), 2) AS credits
FROM SNOWFLAKE.ACCOUNT_USAGE.METERING_HISTORY
WHERE start_time >= DATEADD('day', -30, CURRENT_TIMESTAMP())
GROUP BY service_type, name
ORDER BY credits DESC;

-- 2. Is the system compute pool still billing? (last 24h)
SELECT ROUND(SUM(credits_used), 3) AS credits_last_24h, MAX(start_time) AS last_charged_hour
FROM SNOWFLAKE.ACCOUNT_USAGE.METERING_HISTORY
WHERE name = 'SYSTEM_COMPUTE_POOL_CPU'
  AND start_time >= DATEADD('hour', -24, CURRENT_TIMESTAMP());

-- 3. What is running on container compute right now?
SHOW SERVICES IN ACCOUNT;
SHOW COMPUTE POOLS;

-- 4. Stop it. The service itself is SYSTEM$MANAGED (ALTER SERVICE is denied),
--    but suspending the pool suspends every service on it.
--    Suspending alone was not enough: with AUTO_RESUME = TRUE the managed service
--    restarted the pool the same minute (and opening Streamlit in Workspaces woke it).
--    The pool is owned by ACCOUNTADMIN, so turn auto-resume off first, then suspend.
ALTER COMPUTE POOL SYSTEM_COMPUTE_POOL_CPU SET AUTO_RESUME = FALSE;
ALTER COMPUTE POOL SYSTEM_COMPUTE_POOL_CPU SUSPEND;
SHOW COMPUTE POOLS;   -- expect state STOPPING/SUSPENDED, auto_resume false
