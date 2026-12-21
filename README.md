# Slurm Job Analytics on Snowflake

An end-to-end analytics platform for HPC job accounting data: synthetic Slurm `sacct` exports
loaded into Snowflake, cleaned into a validated analytics layer, surfaced in a findings-first
Streamlit dashboard, and queryable in plain English through Cortex Analyst, with an evaluation
harness that measures how often the LLM gets the answer right.

![Dashboard demo: scrolling the findings, then asking a question in plain English](docs/images/demo.gif)

> **All data is synthetic.** No real users, clusters, or employer data were used.
> The generator produces the same pipe-delimited format as `sacct -P`, so the pipeline
> would load a real export unchanged.

**Built with:** Snowflake (warehouses, stages, `COPY INTO`, SQL UDFs, views, semantic views,
resource monitors, RBAC) · Streamlit in Snowflake · Cortex Analyst · Python · Altair

---

## Results at a glance

| | |
|---|---|
| Cluster modeled | 2,000 CPU cores + 64 × A100 80GB (with MIG), Sep–Nov 2026 |
| Data | 100,047 jobs, 230 user/account associations |
| Biggest finding | 28% of jobs that took a whole A100 would fit the smallest MIG slice. Right-sizing them frees **~12 A100s** of capacity |
| Metric validation | Core metrics cross-checked against an independent Python implementation |
| LLM accuracy (Cortex Analyst) | **87.5% → 93.8% → 100%** on a 16-question eval set, stable across 4 runs |
| Cost controls | Hard credit cap enforced through RBAC; a billing audit found and stopped compute that bypassed it |

---

## Why this project

HPC centers get the same questions over and over: *Do we need more GPUs? Are our MIG slices the
right size? Which groups need help? Who still has access but never uses it?* Answering them with
ad-hoc `sacct` scripts is slow, and long date ranges put load on the scheduler's accounting database.

This project answers them from a separate analytics store: load accounting exports, clean them
once, and let both dashboards and plain-English questions read from the same verified layer.

---

## Architecture

```mermaid
flowchart LR
    A["generate_sacct.py<br/>synthetic sacct -P export"] -->|upload| B["Internal stage<br/>SACCT_STAGE"]
    B -->|COPY INTO| C["RAW schema<br/>all text, untouched"]
    C -->|"view + SQL UDFs"| D["ANALYTICS.JOBS<br/>typed + seff-style metrics"]
    D --> E["Streamlit dashboard<br/>5 computed findings"]
    D --> F["Semantic view<br/>SLURM_JOBS_SV"]
    F --> G["Cortex Analyst<br/>question to SQL"]
    G --> E
    G --> H["Eval harness<br/>16 questions, graded"]
    H --> I["ANALYST_EVAL_RESULTS<br/>run-over-run accuracy"]
```

| Layer | What it does | Slurm analogy |
|---|---|---|
| Stage | Landing zone for uploaded files | `scp` to `/scratch` before submitting |
| `RAW` | Values exactly as exported (`None`, `1-00:00:00`, `13925525K`) | Archived raw logs, never edited |
| `ANALYTICS.JOBS` | Real timestamps, seconds, GB, GPU-equivalents, efficiency ratios | `seff` for every job at once |
| Warehouse `SLURM_WH` | X-Small compute, suspends after 60 s idle | Node power saving (`SuspendTime`) |
| Resource monitor | 20-credit hard cap | `GrpTRESMins` on an account |
| Role `SLURM_DEV` | Can use compute, can't resize it or raise the cap | A user who can submit but not edit `slurm.conf` |

---

## The dashboard: five findings

Each headline is computed from a live query. Load new data and the sentences rewrite themselves.
Queries are cached for an hour, so browsing the dashboard doesn't keep re-running them on the warehouse.

![KPIs, queue pressure and the GPU right-sizing advisor](docs/images/01-overview.png)

1. **Full-GPU jobs wait 8.9× as long as CPU jobs.** Median wait is 152 min on `gpu` vs 17 min on `cpu`. One in ten `gpu` jobs waits over 10.9 hours.
2. **28% of full-A100 jobs would fit the smallest MIG slice.** Of 7,326 whole-GPU jobs, 28% peaked under 10 GB of GPU memory and 35% would fit *some* slice. Moving them frees ~26,800 GPU-hours, the same as **12.3 A100s running nonstop**, without buying hardware. The advisor maps each job's peak GPU memory to the smallest A100 80GB MIG profile that covers it.
3. **Allocated CPU is only 69% used across the cluster.** The worst account left ~156,600 core-hours idle (52% efficiency). These are the groups where a `seff` review or training session pays off.
4. **3 accounts time out at least twice the cluster rate** (17–19% vs 6.2%). Likely wrong `--time` estimates or missing checkpointing.
5. **30 users and 4 accounts have access but ran nothing in three months.** Unused accounts are attack surface: review, then disable.

![CPU waste by account and timeout rates](docs/images/02-findings.png)

---

## Plain-English questions with Cortex Analyst

A **semantic view** (`sql/13_semantic_view.sql`) gives the LLM what raw column names can't: what
each field means, which words people use for it ("project" = account, "queue" = partition), and
rules like *"GPU jobs means the full-A100 partition unless MIG is mentioned."*

![Asking a question: Cortex Analyst writes the SQL, the app runs it](docs/images/03-ask.png)

### Evaluating it instead of trusting it

A text-to-SQL feature is only useful if its answers are right, so the app includes an evaluation harness:

- **16 questions with reference SQL** written against the validated `JOBS` view. Expected answers come from the data, not hard-coded numbers.
- **Three grading modes:** exact results (rounding-tolerant), correct top row for ranking questions, and one **out-of-scope question** that passes only if Analyst *declines* to answer. That checks for hallucination.
- **Every run is saved** with a label, so changes can be measured.

| Run | Runs | Accuracy | What changed |
|---|---|---|---|
| `baseline` | 2 | 87.5% | — |
| `grader-fix` | 1 | 93.8% | Fixed a bug in **the harness itself**: `ROUND()` returned numpy integers, which the grader read as text and marked correct answers wrong |
| `semantic-v2` | 4 | **100%** | Analyst had guessed the value `'A100 80GB'` (the real one is `'A100 80GB (full)'`). Fix: list exact category values in the semantic view and add a dedicated `mig_slice` dimension |

![Evaluation run: 16/16](docs/images/04-eval.png)
![Accuracy across runs](docs/images/05-eval-comparison.png)

*Screenshot taken after the third `semantic-v2` run. A fourth run also scored 100%. All runs are in [`docs/data/analyst_eval_results.csv`](docs/data/analyst_eval_results.csv).*

Two things worth noting:

- **The same question produced different SQL on different runs.** LLM output isn't deterministic, so the final configuration was run four times, not once.
- **100% is on this eval set, not a general claim.** The 16 questions were written by the same person who tuned the semantic view, so the set isn't independent. A held-out question set is the next step (see Future work).

---

## Data quality and validation

- **Realistic, messy input on purpose:** `Start = None` for jobs cancelled while pending, `CANCELLED by 18811`, `[D-]HH:MM:SS` durations, memory in `K/M/G` suffixes, GPU usage inside `TRESUsageInMax`.
- **Parsing in reusable SQL functions** (`DURATION_TO_SEC`, `MEM_TO_GB`), with `TRY_` conversions, so one bad row returns NULL instead of failing the query.
- **Independent cross-check:** row counts, median waits per partition, the GPU-waste share and cluster totals were computed separately in Python from the source file and matched Snowflake. The only difference was a rounding-mode edge case: a median of exactly 2.25 rounds to 2.3 in Snowflake and 2.2 in Python (banker's rounding). See `sql/09_validation.sql`.
- **Capacity-realistic totals:** an early version generated a fixed 500k jobs, which implied ~58,000 busy cores, larger than the hardware it claimed to model. The generator now fills a defined cluster to a target utilization (75% CPU, 70% GPU), so totals over the period are physically possible. MIG slices count as fractions of a GPU (`3g.40gb` = 3/7).

---

## Cost controls, and the cost that got past them

**Guardrails:**
- X-Small warehouse, 60-second auto-suspend, created suspended.
- Resource monitor: 20-credit total cap, warnings at 50% and 80%, suspend at 100%, kill at 110%. Attached to every warehouse, including the default one.
- Day-to-day work runs as `SLURM_DEV`, which can use the warehouse but cannot resize it or touch the monitor. **The cap is enforced by permissions, not by remembering to be careful.**
- Dashboard queries cached for an hour.

**What the audit found:** the first Streamlit attempt, created through the Snowsight UI, defaulted
to the **container runtime**. It started a Snowflake-managed service on a shared compute pool, which
the warehouse resource monitor doesn't see. A billing query (`sql/12_cost_audit.sql`) showed it
had used ~6.3 credits as of Dec 10, about **3× all intentional warehouse work combined**.

- The service was owned by `SYSTEM$MANAGED`, so even `ACCOUNTADMIN` couldn't suspend it directly. Suspending its **compute pool** did.
- It **restarted later**: opening the Streamlit editor in the UI woke it, and at teardown it resumed the same minute it was suspended. The final fix was turning off the pool's `AUTO_RESUME`, then suspending it. Later costs were small (~0.6 credits).
- The dashboard was redeployed with SQL on the **warehouse runtime**, so it runs on the capped warehouse (`sql/10_streamlit.sql`).

The teardown check also showed two warehouses Snowflake provisions automatically
(`SNOWFLAKE_LEARNING_WH`, `SYSTEM$STREAMLIT_NOTEBOOK_WH`) with no resource monitor attached. They were
never used here, but a production setup should attach the monitor to every warehouse, including ones it didn't create.

Lesson: a resource monitor caps warehouses, not everything that bills. Check usage by service type, not just the warehouse you created.

---

## Repository layout

```
generator/generate_sacct.py   synthetic sacct -P + sacctmgr roster; history or daily-batch mode
sql/01..14_*.sql              every step, in order, each with comments and a check query
streamlit/streamlit_app.py    dashboard + Ask a question + evaluation harness
docs/images/                  screenshots and demo GIF
docs/data/                    exported eval results (112 graded answers) and hourly activity
```

## Reproduce it

You need a Snowflake account (the 30-day trial works) and Python 3.

```bash
python3 generator/generate_sacct.py --gzip      # writes data/*.txt.gz (seeded, reproducible)
```

Then run the SQL files in order. Each one ends with a check query and its expected result:

| Files | What they set up |
|---|---|
| `01`–`03` | Warehouse, resource monitor, least-privilege role |
| `04`–`06` | Database, stage, raw tables + `COPY INTO` (upload the `.gz` files to the stage first) |
| `07`–`09` | Parsing functions, the `JOBS` view, validation queries |
| `10` | Dashboard deploy on the warehouse runtime (upload `streamlit_app.py` to `APP_STAGE` first) |
| `11` | Reload with a fresh generator run |
| `12` | Cost audit, run as `ACCOUNTADMIN` |
| `13`–`14` | Semantic view for Cortex Analyst; evaluation comparison |
| `15` | Hourly cluster-activity export (`docs/data/replay_hourly.csv`) |

Generator options: `--start 2026-12-01 --days 1` produces a single daily batch with its own seed
and non-overlapping job IDs, the format a scheduled export from a Slurm controller would deliver.

---

## Known limitations

- **Synthetic data.** Patterns (oversized jobs, GPU "hoggers", problem accounts, idle users) were deliberately built in. The point is the pipeline and the method, not the specific percentages.
- **Simplifications vs. real Slurm:** `MaxRSS` and `TRESUsageInMax` normally sit on job-step lines (`.batch`, `.0`); here they're on the job line. Short `TotalCPU` values in `MM:SS.mmm` format aren't parsed.
- **Workload demand, not a scheduler.** Queue waits are sampled per job rather than simulated from congestion. Averages match the modeled cluster (≈76% of 2,000 cores, ≈70% of 64 GPUs), but at peak hours the jobs running at once would need ~3,800 cores and ~125 GPUs. A real scheduler would have queued that excess. Ratio-based findings are unaffected. A discrete-event scheduler simulation would be the fix.
- **The MIG advisor is memory-based only.** A job that fits a slice by memory may still need the compute of a full GPU. Check utilization before moving workloads.
- **Small eval set** (16 questions, same author as the semantic view). See above.
- **The live app ran on a Snowflake trial account** and is no longer running. The screenshots and GIF document it, and everything needed to rebuild it is in this repo.

## Related work

Slurm job efficiency is a well-served problem on live clusters. This project approaches it from the
data-platform and LLM side rather than replacing these tools:

- **[Jobstats](https://github.com/PrincetonUniversity/jobstats)** (Princeton): per-job CPU/GPU efficiency reports built on Prometheus and Grafana.
- **[jobscope](https://github.com/KempnerInstitute/jobscope)** (Kempner Institute): efficiency of completed jobs from `sacct`, enriched with DCGM GPU metrics.
- **[slurm-job-analyzer](https://pypi.org/project/slurm-job-analyzer/)**: GPU-waste and queue analytics from `sacct` exports.
- **[Open XDMoD](https://open.xdmod.org/)**: the established open-source platform for HPC usage reporting.
- **[Cortex Analyst evaluations](https://docs.snowflake.com/en/user-guide/snowflake-cortex/cortex-analyst-evaluations)**: Snowflake's built-in evaluation, which scores a semantic view against its verified queries. The harness here was built from scratch to understand the method and to include an out-of-scope refusal test; comparing the two is listed below.

## Future work

- A held-out evaluation set written separately from the semantic view, plus verified queries
- Run the same questions through Snowflake's native Cortex Analyst evaluations and compare with this harness
- Scheduled incremental loading of daily batches (the generator already produces them)
- A cluster-activity replay page, hosted outside Snowflake

---

*Built by [Eleazar Edmel Pinuela](https://linkedin.com/in/eepinuela), an HPC and Linux systems
administrator moving into ML/AI infrastructure.*
