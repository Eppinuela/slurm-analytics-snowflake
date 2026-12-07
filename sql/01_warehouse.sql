-- 01_warehouse.sql
-- Dedicated X-Small warehouse for the project.
-- Created suspended (no cost until first query); auto-suspends after 60s idle.

USE ROLE ACCOUNTADMIN;

CREATE WAREHOUSE IF NOT EXISTS SLURM_WH
  WAREHOUSE_SIZE = 'XSMALL'
  AUTO_SUSPEND = 60
  AUTO_RESUME = TRUE
  INITIALLY_SUSPENDED = TRUE;

-- Check: SLURM_WH -> size X-Small, state SUSPENDED, auto_suspend 60
SHOW WAREHOUSES;
