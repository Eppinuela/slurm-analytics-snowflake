-- 07_udfs.sql
-- Reusable SQL functions to turn Slurm's text formats into numbers.
-- Note: SQL UDF return type must match the expression type exactly -> ::FLOAT cast.
-- Known limitation: short TotalCPU values printed as MM:SS.mmm by real sacct are not handled.

USE ROLE SLURM_DEV;
USE WAREHOUSE SLURM_WH;
USE SCHEMA SLURM_ANALYTICS.ANALYTICS;

-- Slurm duration [D-]HH:MM:SS  ->  seconds
-- Trick: prefix '0-' when there is no day part so every value is days-HH:MM:SS
CREATE OR REPLACE FUNCTION DURATION_TO_SEC(d VARCHAR)
  RETURNS NUMBER
  COMMENT = 'Slurm [D-]HH:MM:SS to seconds'
AS
$$
    TRY_TO_NUMBER(SPLIT_PART(IFF(CONTAINS(d, '-'), d, '0-' || d), '-', 1)) * 86400
  + TRY_TO_NUMBER(SPLIT_PART(SPLIT_PART(IFF(CONTAINS(d, '-'), d, '0-' || d), '-', 2), ':', 1)) * 3600
  + TRY_TO_NUMBER(SPLIT_PART(SPLIT_PART(IFF(CONTAINS(d, '-'), d, '0-' || d), '-', 2), ':', 2)) * 60
  + TRY_TO_NUMBER(SPLIT_PART(SPLIT_PART(IFF(CONTAINS(d, '-'), d, '0-' || d), '-', 2), ':', 3))
$$;

-- Slurm memory with K/M/G/T suffix  ->  GB
CREATE OR REPLACE FUNCTION MEM_TO_GB(v VARCHAR)
  RETURNS FLOAT
  COMMENT = 'Slurm memory string (e.g. 13925525K, 64G) to GB'
AS
$$
  (CASE UPPER(RIGHT(v, 1))
    WHEN 'K' THEN TRY_TO_NUMBER(LEFT(v, LENGTH(v) - 1)) / 1048576
    WHEN 'M' THEN TRY_TO_NUMBER(LEFT(v, LENGTH(v) - 1)) / 1024
    WHEN 'G' THEN TRY_TO_NUMBER(LEFT(v, LENGTH(v) - 1))
    WHEN 'T' THEN TRY_TO_NUMBER(LEFT(v, LENGTH(v) - 1)) * 1024
  END)::FLOAT
$$;

-- Check: 86400 | 5757 | NULL | 13.28 | 44.61 | 64
SELECT
  DURATION_TO_SEC('1-00:00:00') AS one_day,
  DURATION_TO_SEC('01:35:57')   AS short_job,
  DURATION_TO_SEC(NULL)         AS null_in,
  ROUND(MEM_TO_GB('13925525K'), 2) AS rss_gb,
  ROUND(MEM_TO_GB('45685M'), 2)    AS vram_gb,
  MEM_TO_GB('64G')                 AS req_gb;
