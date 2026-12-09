"""Slurm Job Analytics: findings-first dashboard (Streamlit in Snowflake, warehouse runtime).

Layout: headline KPIs, then five findings. Each finding is one sentence computed
from the data plus one chart. Finding 2 doubles as a GPU right-sizing advisor.

Cost: every query is cached for an hour (st.cache_data), so clicking around
does not re-run queries on the warehouse.
"""
from decimal import Decimal

import altair as alt
import streamlit as st
from snowflake.snowpark.context import get_active_session

st.set_page_config(page_title="Slurm Job Analytics", layout="wide")
session = get_active_session()

JOBS = "SLURM_ANALYTICS.ANALYTICS.JOBS"
ROSTER = "SLURM_ANALYTICS.RAW.SACCTMGR_ASSOC"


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

st.divider()
st.caption(
    "Pipeline: synthetic sacct -P export -> Snowflake stage -> RAW -> ANALYTICS.JOBS view -> this app. "
    "Metrics validated against an independent Python implementation. "
    "Coming next: ask questions in plain English (Cortex Analyst)."
)
