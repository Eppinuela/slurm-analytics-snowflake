-- 11_reload.sql
-- Replace the data with a new generator run (e.g. after resizing the cluster).
-- Order matters: clear stage + tables, upload new files, then re-run the COPYs.

USE ROLE SLURM_DEV;
USE WAREHOUSE SLURM_WH;
USE SCHEMA SLURM_ANALYTICS.RAW;

-- 1. Delete old files from the stage (stage only; your local files are untouched)
REMOVE @SACCT_STAGE;

-- 2. Empty the RAW tables. TRUNCATE also clears COPY's load history,
--    so the new files will load even though they have the same names.
TRUNCATE TABLE SACCT_JOBS;
TRUNCATE TABLE SACCTMGR_ASSOC;

-- Check: no results
LIST @SACCT_STAGE;

-- 3. Upload the new .gz files (Snowsight: Ingestion -> Add Data -> Load files into a Stage)
-- 4. Re-run the two COPY INTO statements and the row-count check from 06_raw_load.sql
--    Expect: SACCT_JOBS = 100,047 ; SACCTMGR_ASSOC = 230
