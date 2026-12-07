-- 04_database.sql
-- Project database owned by SLURM_DEV, split into two layers:
--   RAW       = sacct data exactly as loaded (never edited; rebuild source)
--   ANALYTICS = cleaned, typed tables/views the dashboard reads

USE ROLE SLURM_DEV;

CREATE DATABASE IF NOT EXISTS SLURM_ANALYTICS;
CREATE SCHEMA IF NOT EXISTS SLURM_ANALYTICS.RAW;
CREATE SCHEMA IF NOT EXISTS SLURM_ANALYTICS.ANALYTICS;

-- Check: ANALYTICS, INFORMATION_SCHEMA, PUBLIC, RAW (owner SLURM_DEV)
SHOW SCHEMAS IN DATABASE SLURM_ANALYTICS;
