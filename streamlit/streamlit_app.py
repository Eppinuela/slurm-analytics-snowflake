"""Slurm Job Analytics: findings-first dashboard (Streamlit in Snowflake, warehouse runtime).

Layout: headline KPIs, then five findings. Each finding is one sentence computed
from the data plus one chart. Finding 2 doubles as a GPU right-sizing advisor.

Cost: every query is cached for an hour (st.cache_data), so clicking around
does not re-run queries on the warehouse.
"""
import json
import numbers
import uuid
from datetime import date, datetime
from decimal import Decimal

import _snowflake  # Streamlit-in-Snowflake bridge to Snowflake REST APIs (no credentials needed)
import altair as alt
import numpy as np
import pandas as pd
import streamlit as st
from snowflake.snowpark.context import get_active_session

st.set_page_config(page_title="Slurm Job Analytics", layout="wide")
session = get_active_session()

JOBS = "SLURM_ANALYTICS.ANALYTICS.JOBS"
ROSTER = "SLURM_ANALYTICS.RAW.SACCTMGR_ASSOC"
SEMANTIC_VIEW = "SLURM_ANALYTICS.ANALYTICS.SLURM_JOBS_SV"
EVAL_TABLE = "ANALYST_EVAL_RESULTS"  # created in the app's schema (ANALYTICS) on first run


@st.cache_data(ttl=3600)
def run(sql):
    """Run a query once and reuse the result for an hour (saves warehouse time).

    Snowflake NUMBER columns arrive as Python Decimals, which charts can't
    serialize, so convert them to floats here, once.
    """
    df = session.sql(sql).to_pandas()
    for col in df.columns:
        if df[col].map(lambda v: isinstance(v, Decimal)).any():
            df[col] = df[col].astype(float)
    return df


def bar(df, x, y, x_title, y_title, sort="-x", fmt=",.0f"):
    """Horizontal bar chart, largest first."""
    return (
        alt.Chart(df)
        .mark_bar()
        .encode(
            x=alt.X(f"{x}:Q", title=x_title, axis=alt.Axis(format=fmt)),
            y=alt.Y(f"{y}:N", title=y_title, sort=sort),
            tooltip=[y, alt.Tooltip(x, format=fmt)],
        )
        .properties(height=alt.Step(26))
    )


# --- Header + KPIs -----------------------------------------------------------
st.title("Slurm Job Analytics")
st.caption(
    "Synthetic sacct data for a 2,000-core / 64x A100 80GB (MIG) cluster, Sep–Nov 2026. "
    "No real users or cluster data."
)

kpi = run(f"""
    SELECT COUNT(*)                                                  AS jobs,
           SUM(cpu_hours)                                            AS cpu_hours,
           SUM(gpu_hours)                                            AS gpu_hours,
           100 * COUNT_IF(state <> 'COMPLETED') / COUNT(*)           AS pct_not_completed
    FROM {JOBS}
""").iloc[0]

c1, c2, c3, c4 = st.columns(4)
c1.metric("Jobs", f"{int(kpi['JOBS']):,}")
c2.metric("CPU core-hours", f"{float(kpi['CPU_HOURS']):,.0f}")
c3.metric("GPU-hours (A100-equiv.)", f"{float(kpi['GPU_HOURS']):,.0f}")
c4.metric("Jobs not completed", f"{float(kpi['PCT_NOT_COMPLETED']):.1f}%")

st.divider()

# --- Finding 1: queue pressure ----------------------------------------------
waits = run(f"""
    SELECT partition_name                                  AS partition,
           MEDIAN(queue_wait_min)                          AS median_wait_min,
           APPROX_PERCENTILE(queue_wait_min, 0.9)          AS p90_wait_min
    FROM {JOBS}
    WHERE started
    GROUP BY partition_name
""")
w = waits.set_index("PARTITION")
gpu_vs_cpu = float(w.loc["gpu", "MEDIAN_WAIT_MIN"]) / float(w.loc["cpu", "MEDIAN_WAIT_MIN"])

st.subheader(
    f"1. Full-GPU jobs wait {gpu_vs_cpu:.1f}x as long as CPU jobs"
    if gpu_vs_cpu >= 1 else
    f"1. Full-GPU jobs wait less than CPU jobs ({gpu_vs_cpu:.1f}x)"
)
st.write(
    f"Median queue wait is **{float(w.loc['gpu', 'MEDIAN_WAIT_MIN']):.0f} min** on the `gpu` "
    f"partition vs **{float(w.loc['cpu', 'MEDIAN_WAIT_MIN']):.0f} min** on `cpu`. "
    f"One in ten `gpu` jobs waits over **{float(w.loc['gpu', 'P90_WAIT_MIN']) / 60:.1f} hours**. "
    "Finding 2 shows part of the fix doesn't need new hardware."
)
st.altair_chart(
    bar(waits, "MEDIAN_WAIT_MIN", "PARTITION", "Median queue wait (minutes)", "Partition", fmt=",.1f"),
    use_container_width=True,
)

# --- Finding 2: GPU right-sizing advisor --------------------------------------
advice = run(f"""
    WITH full_gpu AS (
        SELECT elapsed_sec, gpus, gpu_hours,
               CASE
                   WHEN gpu_mem_used_gb <= 10 THEN '1g.10gb'
                   WHEN gpu_mem_used_gb <= 20 THEN '2g.20gb'
                   WHEN gpu_mem_used_gb <= 40 THEN '3g.40gb'
               END AS suggested_slice
        FROM {JOBS}
        WHERE partition_name = 'gpu' AND started AND gpu_mem_used_gb IS NOT NULL
    )
    SELECT COALESCE(suggested_slice, 'keep full A100')                 AS suggestion,
           COUNT(*)                                                   AS jobs,
           SUM(gpu_hours)                                             AS gpu_hours_used,
           SUM(IFF(suggested_slice IS NULL, 0,
                   elapsed_sec / 3600 * gpus
                   * (1 - TRY_TO_NUMBER(LEFT(suggested_slice, 1)) / 7)))  AS gpu_hours_freed
    FROM full_gpu
    GROUP BY 1
    ORDER BY 1
""")
period_hours = float(run(f"""
    SELECT DATEDIFF('hour', MIN(submit_time), MAX(submit_time)) AS h FROM {JOBS}
""").iloc[0]["H"])

total_full = int(advice["JOBS"].sum())
smallest = advice.loc[advice["SUGGESTION"] == "1g.10gb", "JOBS"].sum()
any_slice = advice.loc[advice["SUGGESTION"] != "keep full A100", "JOBS"].sum()
freed_hours = float(advice["GPU_HOURS_FREED"].sum())
gpus_freed = freed_hours / period_hours

st.subheader(
    f"2. {100 * smallest / total_full:.0f}% of full-A100 jobs would fit the smallest MIG slice"
)
st.write(
    f"Of **{total_full:,}** jobs that took a whole 80 GB A100, **{100 * smallest / total_full:.0f}%** "
    f"peaked under 10 GB of GPU memory, and **{100 * any_slice / total_full:.0f}%** would fit some MIG slice. "
    f"Moving them frees about **{freed_hours:,.0f} GPU-hours**, the same as "
    f"**{gpus_freed:.1f} A100s running nonstop**."
)
left, right = st.columns([3, 2])
left.altair_chart(
    bar(advice, "JOBS", "SUGGESTION", "Full-A100 jobs", "Peak memory fits", sort="-x"),
    use_container_width=True,
)
right.dataframe(
    advice.rename(columns={
        "SUGGESTION": "Suggested",
        "JOBS": "Jobs",
        "GPU_HOURS_USED": "GPU-h used",
        "GPU_HOURS_FREED": "GPU-h freed",
    }).round(0).set_index("Suggested"),
    use_container_width=True,
)
st.caption(
    "Advisor rule: smallest A100 80GB MIG profile whose memory covers the job's peak GPU memory. "
    "Memory-based only. Check compute needs (GPU utilization) before moving a workload."
)

# --- Finding 3: CPU waste by account ----------------------------------------
waste = run(f"""
    SELECT account,
           SUM(cpu_hours)                                       AS core_hours_alloc,
           SUM(total_cpu_sec) / 3600                            AS core_hours_used,
           SUM(cpu_hours) - SUM(total_cpu_sec) / 3600           AS core_hours_wasted,
           DIV0NULL(SUM(total_cpu_sec) / 3600, SUM(cpu_hours))  AS cpu_efficiency
    FROM {JOBS}
    WHERE started AND elapsed_sec > 0
    GROUP BY account
    ORDER BY core_hours_wasted DESC
    LIMIT 10
""")
cluster_eff = float(run(f"""
    SELECT DIV0NULL(SUM(total_cpu_sec) / 3600, SUM(cpu_hours)) AS e
    FROM {JOBS} WHERE started AND elapsed_sec > 0
""").iloc[0]["E"])
top = waste.iloc[0]

st.subheader(f"3. Allocated CPU is only {100 * cluster_eff:.0f}% used across the cluster")
st.write(
    f"Jobs used **{100 * cluster_eff:.0f}%** of the CPU time they reserved. The worst account, "
    f"`{top['ACCOUNT']}`, left **{float(top['CORE_HOURS_WASTED']):,.0f} core-hours** idle "
    f"({100 * float(top['CPU_EFFICIENCY']):.0f}% efficiency). These are the groups where a "
    "`seff` review or a short training session pays off."
)
st.altair_chart(
    bar(waste, "CORE_HOURS_WASTED", "ACCOUNT", "Reserved but unused core-hours", "Account"),
    use_container_width=True,
)

# --- Finding 4: failures ----------------------------------------------------
fails = run(f"""
    SELECT account,
           COUNT(*)                                          AS jobs,
           100 * COUNT_IF(state = 'TIMEOUT') / COUNT(*)      AS timeout_pct,
           100 * COUNT_IF(state = 'OUT_OF_MEMORY') / COUNT(*) AS oom_pct
    FROM {JOBS}
    GROUP BY account
    HAVING COUNT(*) >= 200
    ORDER BY timeout_pct DESC
    LIMIT 10
""")
overall_to = float(run(f"""
    SELECT 100 * COUNT_IF(state = 'TIMEOUT') / COUNT(*) AS t FROM {JOBS}
""").iloc[0]["T"])
hot = fails[fails["TIMEOUT_PCT"].astype(float) >= 2 * overall_to]

st.subheader(f"4. {len(hot)} accounts time out at least twice the cluster rate")
st.write(
    f"The cluster-wide timeout rate is **{overall_to:.1f}%**. "
    + (
        ", ".join(f"`{a}` ({float(t):.0f}%)" for a, t in zip(hot["ACCOUNT"], hot["TIMEOUT_PCT"]))
        + " are well above it: likely wrong `--time` estimates or missing checkpointing."
        if len(hot) else "No account stands out."
    )
)
st.altair_chart(
    bar(fails, "TIMEOUT_PCT", "ACCOUNT", "Jobs that hit the time limit (%)", "Account (≥200 jobs)",
        fmt=",.1f"),
    use_container_width=True,
)

# --- Finding 5: idle access -------------------------------------------------
idle = run(f"""
    WITH active AS (SELECT DISTINCT user_name FROM {JOBS})
    SELECT r.account,
           COUNT(*)                         AS users,
           COUNT_IF(a.user_name IS NULL)    AS idle_users
    FROM {ROSTER} r
    LEFT JOIN active a ON r.user_name = a.user_name
    GROUP BY r.account
    HAVING COUNT_IF(a.user_name IS NULL) > 0
    ORDER BY idle_users DESC
""")
idle_users = int(idle["IDLE_USERS"].sum())
idle_accounts = idle[idle["USERS"] == idle["IDLE_USERS"]]

st.subheader(
    f"5. {idle_users} users and {len(idle_accounts)} accounts have access but ran nothing"
)
st.write(
    f"**{idle_users}** users ran zero jobs in three months, and **{len(idle_accounts)}** accounts "
    "had no activity at all. Unused accounts are attack surface: review, then disable or archive."
)
st.dataframe(
    idle.rename(columns={"ACCOUNT": "Account", "USERS": "Users", "IDLE_USERS": "Idle users"})
    .set_index("Account"),
    use_container_width=True,
)

# =============================================================================
# Cortex Analyst: plain-English questions -> SQL, plus an evaluation harness
# =============================================================================


def ask_analyst(question):
    """Send one question to Cortex Analyst. Returns (text, sql, error)."""
    body = {
        "messages": [{"role": "user", "content": [{"type": "text", "text": question}]}],
        "semantic_view": SEMANTIC_VIEW,
    }
    resp = _snowflake.send_snow_api_request(
        "POST", "/api/v2/cortex/analyst/message", {}, {}, body, None, 60000
    )
    content = json.loads(resp["content"])
    if resp["status"] >= 400:
        return None, None, f"HTTP {resp['status']}: {content.get('message', content)}"
    text, sql = [], None
    for item in content["message"]["content"]:
        if item["type"] == "text":
            text.append(item["text"])
        elif item["type"] == "sql":
            sql = item["statement"]
        elif item["type"] == "suggestions":
            text.append("Try instead: " + " / ".join(item["suggestions"]))
    return "\n\n".join(text), sql, None


def run_sql(sql):
    """Run SQL without caching (generated SQL changes every time)."""
    df = session.sql(sql.strip().rstrip(";")).to_pandas()
    for col in df.columns:
        if df[col].map(lambda v: isinstance(v, Decimal)).any():
            df[col] = df[col].astype(float)
    return df


st.divider()
st.header("Ask a question")
st.caption(
    "Cortex Analyst turns your question into SQL using the semantic view SLURM_JOBS_SV. "
    "Each question uses a small amount of AI credits."
)
q = st.text_input("Question", placeholder="Which 5 accounts wasted the most CPU core-hours in October?")
if st.button("Ask") and q.strip():
    with st.spinner("Asking Cortex Analyst..."):
        text, sql, err = ask_analyst(q)
    if err:
        st.error(err)
    else:
        if text:
            st.write(text)
        if sql:
            st.code(sql, language="sql")
            try:
                st.dataframe(run_sql(sql), use_container_width=True)
            except Exception as e:  # show bad SQL instead of crashing the page
                st.error(f"Generated SQL failed: {e}")

# --- Evaluation set: question + reference SQL (answers come from the data, not hard-coded) ---
# mode "rows": same row count and every reference value found in the answer
# mode "top1": the reference value appears in the answer's FIRST row (ranking questions)
# mode "refuse": the question is out of scope; pass if Analyst returns no SQL
EVAL_SET = [
    ("Q01", "How many jobs were submitted in total?", "rows",
     f"SELECT COUNT(*) FROM {JOBS}"),
    ("Q02", "What is the median queue wait in minutes for each partition?", "rows",
     f"SELECT MEDIAN(queue_wait_min) FROM {JOBS} WHERE started GROUP BY partition_name"),
    ("Q03", "Which account used the most GPU-hours?", "top1",
     f"SELECT account FROM {JOBS} GROUP BY account ORDER BY SUM(gpu_hours) DESC LIMIT 1"),
    ("Q04", "What is the timeout rate for the project proj_bio07?", "rows",
     f"SELECT 100 * COUNT_IF(state = 'TIMEOUT') / COUNT(*) FROM {JOBS} WHERE account = 'proj_bio07'"),
    ("Q05", "How many jobs ran out of memory in October 2026?", "rows",
     f"SELECT COUNT(*) FROM {JOBS} WHERE state = 'OUT_OF_MEMORY' "
     f"AND submit_time >= '2026-10-01' AND submit_time < '2026-11-01'"),
    ("Q06", "What is the CPU efficiency of the cpu partition?", "rows",
     f"SELECT DIV0NULL(SUM(total_cpu_sec) / 3600, SUM(cpu_hours)) FROM {JOBS} "
     f"WHERE partition_name = 'cpu'"),
    ("Q07", "List the 5 accounts with the most wasted CPU core-hours.", "rows",
     f"SELECT account FROM {JOBS} GROUP BY account "
     f"ORDER BY SUM(cpu_hours) - SUM(total_cpu_sec) / 3600 DESC LIMIT 5"),
    ("Q08", "How many GPU-hours were used on MIG slices?", "rows",
     f"SELECT SUM(gpu_hours) FROM {JOBS} WHERE partition_name = 'mig'"),
    ("Q09", "What percentage of jobs did not complete successfully?", "rows",
     f"SELECT 100 * COUNT_IF(state <> 'COMPLETED') / COUNT(*) FROM {JOBS}"),
    ("Q10", "Which day of the week has the most job submissions?", "top1",
     f"SELECT submit_dow FROM {JOBS} GROUP BY submit_dow ORDER BY COUNT(*) DESC LIMIT 1"),
    ("Q11", "How many different users submitted jobs in November 2026?", "rows",
     f"SELECT COUNT(DISTINCT user_name) FROM {JOBS} "
     f"WHERE submit_time >= '2026-11-01' AND submit_time < '2026-12-01'"),
    ("Q12", "What is the median queue wait for GPU jobs submitted on weekends?", "rows",
     f"SELECT MEDIAN(queue_wait_min) FROM {JOBS} WHERE partition_name = 'gpu' AND started "
     f"AND submit_dow IN ('Sat', 'Sun')"),
    ("Q13", "How many full A100 jobs used less than 10 GB of GPU memory?", "rows",
     f"SELECT COUNT(*) FROM {JOBS} WHERE partition_name = 'gpu' AND gpu_mem_used_gb < 10"),
    ("Q14", "Which MIG profile was used by the most jobs?", "top1",
     f"SELECT COUNT(*) FROM {JOBS} WHERE mig_profile IS NOT NULL "
     f"GROUP BY mig_profile ORDER BY COUNT(*) DESC LIMIT 1"),
    ("Q15", "Show total reserved CPU core-hours per month.", "rows",
     f"SELECT SUM(cpu_hours) FROM {JOBS} GROUP BY DATE_TRUNC('month', submit_time)"),
    ("Q16", "Which users have an account but never submitted a job?", "refuse", None),
]


def norm_values(df):
    """All cell values, normalized: numbers as floats, text lowercased."""
    out = []
    for v in df.to_numpy().ravel():
        if v is None or (isinstance(v, float) and pd.isna(v)):
            continue
        if isinstance(v, (bool, np.bool_)):
            out.append(str(bool(v)).lower())
        elif isinstance(v, (numbers.Number, Decimal)):
            # numbers.Number covers Python AND numpy ints/floats (ROUND() returns numpy int64)
            out.append(float(v))
        elif isinstance(v, (date, datetime, pd.Timestamp)):
            out.append(str(v)[:10])
        else:
            out.append(str(v).strip().lower())
    return out


def found(ref, values):
    """Is the reference value in the answer? Numbers allow rounding differences."""
    if isinstance(ref, float):
        tol = max(0.006 * abs(ref), 0.051 if abs(ref) >= 1 else 0.006)
        return any(isinstance(v, float) and abs(v - ref) <= tol for v in values)
    return ref in values


def grade(mode, ref_df, ans_df, sql):
    if mode == "refuse":
        return sql is None, "no SQL returned" if sql is None else "answered an out-of-scope question"
    if ans_df is None:
        return False, "no result"
    ref_vals = norm_values(ref_df)
    if mode == "top1":
        ok = all(found(r, norm_values(ans_df.head(1))) for r in ref_vals)
        return ok, "top row matches" if ok else "top row differs"
    if len(ans_df) != len(ref_df):
        return False, f"{len(ans_df)} rows, expected {len(ref_df)}"
    missing = [r for r in ref_vals if not found(r, norm_values(ans_df))]
    return not missing, "all values match" if not missing else f"missing {missing[:3]}"


st.divider()
st.header("Evaluate Cortex Analyst")
st.caption(
    f"Runs {len(EVAL_SET)} questions with known answers (reference SQL against the verified JOBS view), "
    f"grades each one, and appends results to ANALYTICS.{EVAL_TABLE}. Uses {len(EVAL_SET)} Analyst calls per run."
)
label = st.text_input("Run label", value="baseline")
if st.button(f"Run evaluation ({len(EVAL_SET)} questions)"):
    run_id, rows = str(uuid.uuid4())[:8], []
    bar_ = st.progress(0)
    for i, (qid, question, mode, ref_sql) in enumerate(EVAL_SET):
        text, sql, err = ask_analyst(question)
        ans_df, note = None, err or ""
        if sql:
            try:
                ans_df = run_sql(sql)
            except Exception as e:
                note = f"SQL error: {str(e)[:120]}"
        ref_df = run_sql(ref_sql) if ref_sql else None
        passed, why = (False, note) if err else grade(mode, ref_df, ans_df, sql)
        rows.append({
            "RUN_ID": run_id, "RUN_LABEL": label, "RUN_AT": datetime.utcnow().isoformat(),
            "QID": qid, "QUESTION": question, "MODE": mode, "PASSED": bool(passed),
            "REASON": why if not note or passed else f"{why} {note}".strip(),
            "ANALYST_SQL": sql or "",
        })
        bar_.progress((i + 1) / len(EVAL_SET))
    results = pd.DataFrame(rows)
    score = results["PASSED"].mean()
    st.metric(f"Accuracy ({label})", f"{100 * score:.0f}%  ({results['PASSED'].sum()}/{len(results)})")
    st.dataframe(results[["QID", "QUESTION", "PASSED", "REASON"]].set_index("QID"),
                 use_container_width=True)
    session.write_pandas(results, EVAL_TABLE, auto_create_table=True, overwrite=False)
    st.caption(f"Saved as run {run_id}. Compare runs: SELECT RUN_LABEL, AVG(PASSED::INT) "
               f"FROM ANALYTICS.{EVAL_TABLE} GROUP BY 1;")

st.divider()
st.caption(
    "Pipeline: synthetic sacct -P export -> Snowflake stage -> RAW -> ANALYTICS.JOBS view -> this app. "
    "Metrics validated against an independent Python implementation."
)
