"""Slurm Job Analytics dashboard (Streamlit in Snowflake, warehouse runtime)."""
import streamlit as st
from snowflake.snowpark.context import get_active_session

st.set_page_config(page_title="Slurm Job Analytics", layout="wide")
session = get_active_session()

st.title("Slurm Job Analytics")
st.caption("Synthetic sacct data · 500k jobs · Sep–Nov 2026 · A100 80GB + MIG")


@st.cache_data(ttl=3600)
def run(sql):
    """Run a query once and reuse the result for an hour (saves warehouse time)."""
    return session.sql(sql).to_pandas()


# --- Top-line numbers -------------------------------------------------------
kpi = run("""
    SELECT COUNT(*)                                                  AS jobs,
           ROUND(SUM(cpu_hours))                                     AS cpu_hours,
           ROUND(SUM(gpu_hours))                                     AS gpu_hours,
           ROUND(100 * COUNT_IF(state <> 'COMPLETED') / COUNT(*), 1) AS pct_not_completed
    FROM SLURM_ANALYTICS.ANALYTICS.JOBS
""").iloc[0]

c1, c2, c3, c4 = st.columns(4)
c1.metric("Jobs", f"{int(kpi['JOBS']):,}")
c2.metric("CPU-hours", f"{int(kpi['CPU_HOURS']):,}")
c3.metric("GPU-hours", f"{int(kpi['GPU_HOURS']):,}")
c4.metric("Not completed", f"{kpi['PCT_NOT_COMPLETED']}%")

# --- Panel 1: queue pressure ------------------------------------------------
st.subheader("Queue pressure: median wait by partition")
waits = run("""
    SELECT partition_name AS partition,
           ROUND(MEDIAN(queue_wait_min), 1) AS median_wait_min
    FROM SLURM_ANALYTICS.ANALYTICS.JOBS
    WHERE started
    GROUP BY partition_name
    ORDER BY median_wait_min DESC
""")
st.bar_chart(waits, x="PARTITION", y="MEDIAN_WAIT_MIN")
