-- 05_stage.sql
-- File format + internal stage for Slurm -P exports.
-- Flow: local .gz file -> stage (upload) -> RAW table (COPY INTO)
-- RAW keeps values exactly as exported (e.g. Start = 'None'); cleanup happens in ANALYTICS.

USE ROLE SLURM_DEV;
USE SCHEMA SLURM_ANALYTICS.RAW;

CREATE FILE FORMAT IF NOT EXISTS SACCT_PIPE
  TYPE = CSV
  FIELD_DELIMITER = '|'
  SKIP_HEADER = 1
  COMPRESSION = AUTO            -- detects .gz automatically
  COMMENT = 'Slurm -P exports: pipe-delimited, header line';

-- No directory table (it costs warehouse time); use LIST @SACCT_STAGE instead.
CREATE STAGE IF NOT EXISTS SACCT_STAGE
  FILE_FORMAT = SACCT_PIPE
  COMMENT = 'Landing zone for Slurm exports';

-- Check: SACCT_STAGE, type INTERNAL, owner SLURM_DEV
SHOW STAGES;
