-- 14_eval_comparison.sql
-- Cortex Analyst accuracy across evaluation runs (16 questions per run).
-- Results recorded on 2026-12-21:
--   baseline     2 runs   87.5%   Q08 grader bug (numpy int read as text); Q14 Analyst guessed
--                                 'A100 80GB' instead of 'A100 80GB (full)'
--   grader-fix   1 run    93.8%   Q08 fixed; Q14 still wrong (model error, not grader)
--   semantic-v2  2 runs  100.0%   exact gpu_kind values in comment + mig_slice dimension
-- Caveat: 16 questions, written by the same person who tuned the semantic view.
-- 100% on this set is not a general accuracy claim; a held-out set would be the next step.

USE ROLE SLURM_DEV;
USE WAREHOUSE SLURM_WH;

SELECT run_label,
       COUNT(DISTINCT run_id)              AS runs,
       ROUND(100 * AVG(passed::INT), 1)    AS accuracy_pct
FROM SLURM_ANALYTICS.ANALYTICS.ANALYST_EVAL_RESULTS
GROUP BY run_label
ORDER BY MIN(run_at);

-- Which questions failed, per run (the evidence behind each fix)
SELECT run_label, run_id, qid, reason, analyst_sql
FROM SLURM_ANALYTICS.ANALYTICS.ANALYST_EVAL_RESULTS
WHERE NOT passed
ORDER BY run_at, qid;
