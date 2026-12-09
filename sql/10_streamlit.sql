-- 10_streamlit.sql
-- Deploy the dashboard on the WAREHOUSE runtime (queries run on capped SLURM_WH).
-- Why SQL instead of the Snowsight UI: new apps now default to the container
-- runtime (compute pool), which the resource monitor does not cap.
-- Prereq: upload streamlit/streamlit_app.py to APP_STAGE
--   (Snowsight: Ingestion -> Add Data -> Load files into a Stage)

USE ROLE SLURM_DEV;
USE WAREHOUSE SLURM_WH;
USE SCHEMA SLURM_ANALYTICS.ANALYTICS;

CREATE STAGE IF NOT EXISTS APP_STAGE
  COMMENT = 'Streamlit app source code';

-- Check: one row, streamlit_app.py
LIST @APP_STAGE;

CREATE STREAMLIT SLURM_ANALYTICS.ANALYTICS.SLURM_DASHBOARD
  FROM @SLURM_ANALYTICS.ANALYTICS.APP_STAGE
  MAIN_FILE = 'streamlit_app.py'
  QUERY_WAREHOUSE = SLURM_WH
  RUNTIME_NAME = 'SYSTEM$WAREHOUSE_RUNTIME';

-- Check: query_warehouse = SLURM_WH, compute_pool = NULL
DESCRIBE STREAMLIT SLURM_ANALYTICS.ANALYTICS.SLURM_DASHBOARD;

-- ---------------------------------------------------------------------------
-- REDEPLOY after changing streamlit/streamlit_app.py
-- 1. Clear the old copy from the stage:
REMOVE @SLURM_ANALYTICS.ANALYTICS.APP_STAGE;
-- 2. Upload the new streamlit_app.py to APP_STAGE (Ingestion -> Add Data)
-- 3. Recreate the app from the stage (same settings, warehouse runtime):
CREATE OR REPLACE STREAMLIT SLURM_ANALYTICS.ANALYTICS.SLURM_DASHBOARD
  FROM @SLURM_ANALYTICS.ANALYTICS.APP_STAGE
  MAIN_FILE = 'streamlit_app.py'
  QUERY_WAREHOUSE = SLURM_WH
  RUNTIME_NAME = 'SYSTEM$WAREHOUSE_RUNTIME';
