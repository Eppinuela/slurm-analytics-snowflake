-- 03_project_role.sql
-- Least-privilege project role. SLURM_DEV can USE the warehouse and create
-- databases, but cannot resize the warehouse or touch the resource monitor
-- (ACCOUNTADMIN owns those) -> cost guardrails are enforced by RBAC.

USE ROLE ACCOUNTADMIN;

CREATE ROLE IF NOT EXISTS SLURM_DEV
  COMMENT = 'Project role for Slurm job analytics';

-- Best practice: custom roles roll up to SYSADMIN
GRANT ROLE SLURM_DEV TO ROLE SYSADMIN;

GRANT USAGE ON WAREHOUSE SLURM_WH TO ROLE SLURM_DEV;
GRANT CREATE DATABASE ON ACCOUNT TO ROLE SLURM_DEV;

-- Replace <your_username> with your Snowflake user (find it with: SELECT CURRENT_USER();)
GRANT ROLE SLURM_DEV TO USER <your_username>;

-- Check: USAGE on SLURM_WH, CREATE DATABASE on account
SHOW GRANTS TO ROLE SLURM_DEV;

-- Check (switch worksheet role to SLURM_DEV first): returns SLURM_DEV
-- SELECT CURRENT_ROLE();
