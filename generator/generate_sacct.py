#!/usr/bin/env python3
"""
Synthetic Slurm accounting data generator.

Writes two pipe-delimited files that mimic real Slurm exports, so the
Snowflake pipeline would also load real exports unchanged:

  data/sacct_synthetic.txt   jobs, like `sacct -P`
  data/sacctmgr_assoc.txt    user/account roster, like `sacctmgr show assoc -P`

NO real users, accounts, or cluster data are used. Everything is random,
but sized to a plausible cluster (CLUSTER_* settings, filled to a target
utilization) and with deliberate, realistic patterns baked in so the analytics have
something real to find:
  - more submissions on weekdays and during working hours
  - GPU / MIG partitions wait much longer than CPU
  - a few "problem" accounts with high TIMEOUT rates
  - small MIG slices are more popular than big ones
  - some jobs cancelled while still pending (Start = None)
  - "oversizer" users who request far more CPU / memory than they use
  - "GPU hoggers" who take a full A100 80GB but use a few GB of VRAM
  - idle users and idle accounts that exist in the roster but never run jobs

Simplification vs real Slurm: MaxRSS and TRESUsageInMax normally appear on
job-step lines (.batch / .0); here they are put on the job line directly.

Standard library only. Reproducible with --seed.

Usage:
  python3 generator/generate_sacct.py --gzip            # history: Sep-Nov 2026 (recommended)
  python3 generator/generate_sacct.py --gzip --start 2026-12-01 --days 1
      # one daily batch -> data/sacct_daily_2026-12-01.txt.gz (jobs only, no roster)

Daily batches use their own seed and JobID range (1,000,000 + 10,000 x day offset),
so they never collide with the history file or with each other.
"""

import argparse
import gzip
import math
import os
import random
from collections import Counter
from datetime import datetime, timedelta

# ---------------------------------------------------------------------------
# Settings you might want to change
# ---------------------------------------------------------------------------

CLUSTER = "hpc01"
BASE_DATE = datetime(2026, 9, 1)    # start of the historical dataset
START_DATE = BASE_DATE              # first submit day (overridable with --start)
DAYS = 91                           # Sep 1 - Nov 30, 2026 (overridable with --days)

# Cluster capacity: the generator fills it to a target utilization, so totals
# (CPU-hours, GPU-hours) are physically possible for a cluster this size.
CLUSTER_CPU_CORES = 2000            # cores in the debug + cpu partitions
CLUSTER_GPUS = 64                   # A100 80GB, shared by the gpu + mig partitions
TARGET_CPU_UTIL = 0.75
TARGET_GPU_UTIL = 0.70

N_ACCOUNTS = 40                     # accounts that run jobs
N_IDLE_ACCOUNTS = 4                 # accounts in the roster with zero jobs
N_USERS = 200                       # users that run jobs
N_IDLE_USERS = 30                   # users in the roster who never submit
PROBLEM_ACCOUNTS = {"proj_chem03", "proj_phys11", "proj_bio07"}  # high TIMEOUT rate

OVERSIZER_SHARE = 0.12              # users who request far more CPU/mem than they use
GPU_HOGGER_SHARE = 0.25             # of gpu-partition jobs' users: full GPU, tiny VRAM use

# A100 80GB: full-GPU memory and MIG profiles (the "mig" partition) with popularity
GPU_MEM_GB = 80
MIG_PROFILES = {"1g.10gb": 0.45, "2g.20gb": 0.25, "3g.40gb": 0.20, "4g.40gb": 0.10}

# partition -> settings
PARTITIONS = {
    #          share  median wait (min)  timelimits (hours)        cpus choices
    #          share = split WITHIN the CPU side (debug/cpu) or GPU side (mig/gpu)
    #          limits/cpus = (choices, weights): most jobs small and short
    "debug": dict(share=0.20, wait_med=2,   limits=([0.5, 1], [0.6, 0.4]),
                  cpus=([1, 2, 4, 8], [0.4, 0.3, 0.2, 0.1])),
    "cpu":   dict(share=0.80, wait_med=15,  limits=([1, 4, 12, 24, 72], [0.35, 0.30, 0.18, 0.12, 0.05]),
                  cpus=([1, 2, 4, 8, 16, 32, 64, 128], [0.22, 0.15, 0.2, 0.17, 0.12, 0.08, 0.04, 0.02])),
    "mig":   dict(share=0.65, wait_med=45,  limits=([1, 4, 12, 24], [0.35, 0.35, 0.2, 0.1]),
                  cpus=([2, 4, 8], [0.4, 0.4, 0.2])),
    "gpu":   dict(share=0.35, wait_med=180, limits=([4, 12, 24, 72], [0.4, 0.3, 0.2, 0.1]),
                  cpus=([8, 16, 32], [0.4, 0.4, 0.2])),
}

QOS_BY_PARTITION = {
    "debug": ["debug"],
    "cpu": ["normal", "normal", "normal", "long"],
    "mig": ["normal"],
    "gpu": ["normal", "normal", "gpu_priority"],
}

# Base end-state probabilities (adjusted per partition/account below)
BASE_STATES = {
    "COMPLETED": 0.80,
    "FAILED": 0.08,
    "TIMEOUT": 0.05,
    "CANCELLED": 0.045,
    "OUT_OF_MEMORY": 0.02,
    "NODE_FAIL": 0.005,
}

# Submission pattern: relative weight per hour of day (0-23); weekends are quieter
HOUR_WEIGHTS = [2, 1, 1, 1, 1, 1, 2, 4, 8, 10, 10, 9, 7, 9, 10, 10, 9, 7, 5, 4, 4, 3, 3, 2]
WEEKEND_FACTOR = 0.35

HEADER = [
    "JobID", "User", "Account", "Partition", "QOS",
    "Submit", "Start", "End", "Elapsed", "Timelimit",
    "NNodes", "NCPUS", "ReqMem", "AllocTRES", "State", "ExitCode",
    "TotalCPU", "MaxRSS", "TRESUsageInMax",
]

ASSOC_HEADER = ["Cluster", "Account", "User", "Share", "QOS"]

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def fmt_ts(dt):
    """sacct timestamp format: 2026-09-01T08:15:00"""
    return dt.strftime("%Y-%m-%dT%H:%M:%S")


def fmt_duration(seconds):
    """sacct duration format: [D-]HH:MM:SS"""
    seconds = int(seconds)
    days, rem = divmod(seconds, 86400)
    h, rem = divmod(rem, 3600)
    m, s = divmod(rem, 60)
    return f"{days}-{h:02d}:{m:02d}:{s:02d}" if days else f"{h:02d}:{m:02d}:{s:02d}"


def weighted_choice(rng, mapping):
    keys = list(mapping)
    return rng.choices(keys, weights=[mapping[k] for k in keys], k=1)[0]


def build_population(rng):
    """Fake accounts and users. Activity is skewed: a few heavy users."""
    fields = ["bio", "chem", "phys", "geo", "ai", "eng", "climate", "astro"]
    accounts = []
    while len(accounts) < N_ACCOUNTS - len(PROBLEM_ACCOUNTS) + N_IDLE_ACCOUNTS:
        name = f"proj_{rng.choice(fields)}{rng.randint(1, 15):02d}"
        if name not in accounts and name not in PROBLEM_ACCOUNTS:
            accounts.append(name)
    active_accounts = sorted(PROBLEM_ACCOUNTS) + accounts[: N_ACCOUNTS - len(PROBLEM_ACCOUNTS)]
    idle_accounts = accounts[N_ACCOUNTS - len(PROBLEM_ACCOUNTS):]

    users = []
    for i in range(1, N_USERS + 1):
        users.append(
            dict(
                name=f"user{i:03d}",
                account=rng.choice(active_accounts),
                activity=1.0 / (i ** 0.8),          # Zipf-like: user001 is the busiest
                gpu_affinity=rng.random(),          # how GPU-heavy this user is
                oversizer=rng.random() < OVERSIZER_SHARE,
                gpu_hogger=rng.random() < GPU_HOGGER_SHARE,
            )
        )

    # Roster-only users: half in active accounts, half in idle accounts
    idle_users = []
    for i in range(N_USERS + 1, N_USERS + N_IDLE_USERS + 1):
        pool = idle_accounts if i % 2 else active_accounts
        idle_users.append(dict(name=f"user{i:03d}", account=rng.choice(pool)))
    # every idle account gets at least one member
    for j, acc in enumerate(idle_accounts):
        idle_users[j]["account"] = acc

    return users, idle_users, active_accounts, idle_accounts


def submit_time(rng):
    """Pick a submit time following weekday/working-hours patterns."""
    while True:
        day = rng.randrange(DAYS)
        date = START_DATE + timedelta(days=day)
        hour = rng.choices(range(24), weights=HOUR_WEIGHTS, k=1)[0]
        if date.weekday() >= 5 and rng.random() > WEEKEND_FACTOR:
            continue  # reject most weekend picks
        return date + timedelta(hours=hour, seconds=rng.randrange(3600))


def load_factor(dt):
    """Busier times -> longer queue waits."""
    weekday = 1.0 if dt.weekday() < 5 else 0.6
    hourly = HOUR_WEIGHTS[dt.hour] / max(HOUR_WEIGHTS)
    return weekday * (0.5 + hourly)


def pick_partition(rng, side):
    parts = ("mig", "gpu") if side == "gpu" else ("debug", "cpu")
    return weighted_choice(rng, {p: PARTITIONS[p]["share"] for p in parts})


def pick(rng, choices_weights):
    choices, weights = choices_weights
    return rng.choices(choices, weights=weights, k=1)[0]


def pick_state(rng, partition, account):
    probs = dict(BASE_STATES)
    if account in PROBLEM_ACCOUNTS:
        probs["TIMEOUT"] = 0.25
    if partition in ("mig", "gpu"):
        probs["OUT_OF_MEMORY"] = 0.05  # GPU jobs OOM more often
    if partition == "debug":
        probs["TIMEOUT"] = 0.10       # debug limits are short
    return weighted_choice(rng, probs)


# ---------------------------------------------------------------------------
# Job generation
# ---------------------------------------------------------------------------


def make_job(rng, user, side):
    partition = pick_partition(rng, side)
    pcfg = PARTITIONS[partition]
    qos = rng.choice(QOS_BY_PARTITION[partition])

    submit = submit_time(rng)
    limit_s = int(pick(rng, pcfg["limits"]) * 3600)
    ncpus = pick(rng, pcfg["cpus"])
    nnodes = 1 if partition != "cpu" or ncpus <= 64 else rng.choice([1, 2, 4])
    mem_gb = rng.choice([4, 8, 16, 32, 64, 128, 256]) if partition != "debug" else rng.choice([2, 4, 8])

    state = pick_state(rng, partition, user["account"])

    # --- queue wait: lognormal around the partition median, scaled by load
    median_s = pcfg["wait_med"] * 60 * load_factor(submit)
    if qos == "gpu_priority":
        median_s *= 0.4
    wait_s = max(0, int(rng.lognormvariate(math.log(max(median_s, 1)), 1.0)))

    # ~40% of cancellations happen while still pending -> never started
    cancelled_pending = state == "CANCELLED" and rng.random() < 0.4

    # --- GRES / TRES request
    gres, ngpu, gpu_cap_gb, profile = "", 0, 0, ""
    if partition == "mig":
        profile = weighted_choice(rng, MIG_PROFILES)
        ngpu, gpu_cap_gb = 1, int(profile.split(".")[1].rstrip("gb"))
        gres = f",gres/gpu=1,gres/gpu:{profile}=1"
    elif partition == "gpu":
        ngpu = rng.choices([1, 2, 4, 8], weights=[0.70, 0.18, 0.09, 0.03], k=1)[0]
        gpu_cap_gb = GPU_MEM_GB
        nnodes = 2 if ngpu == 8 else 1
        gres = f",gres/gpu={ngpu},gres/gpu:a100={ngpu}"

    if cancelled_pending:
        end = submit + timedelta(seconds=wait_s)  # cancel time
        start_str, elapsed_s, alloc = "None", 0, ""
        total_cpu, max_rss, tres_usage = "00:00:00", "", ""
    else:
        start = submit + timedelta(seconds=wait_s)
        if state == "TIMEOUT":
            run_s = limit_s + rng.randint(0, 120)  # killed shortly after limit
        elif state in ("FAILED", "OUT_OF_MEMORY", "NODE_FAIL"):
            run_s = int(limit_s * rng.uniform(0.0, 0.5))  # fail early-ish
        else:
            run_s = int(limit_s * min(rng.betavariate(2, 3), 0.98))
        run_s = max(run_s, 5)
        end = start + timedelta(seconds=run_s)
        start_str, elapsed_s = fmt_ts(start), run_s
        alloc = f"billing={ncpus},cpu={ncpus}{gres},mem={mem_gb}G,node={nnodes}"

        # --- actual usage (efficiency)
        if user["oversizer"]:
            cpu_eff, mem_eff = rng.uniform(0.02, 0.20), rng.uniform(0.02, 0.15)
        else:
            cpu_eff, mem_eff = rng.betavariate(6, 2), rng.betavariate(4, 3)
        if state == "OUT_OF_MEMORY":
            mem_eff = rng.uniform(0.98, 1.0)  # hit the ceiling
        total_cpu = fmt_duration(run_s * ncpus * cpu_eff)
        max_rss = f"{int(mem_gb * mem_eff * 1024 * 1024)}K"  # sacct reports KiB

        tres_usage = ""
        if ngpu:
            if partition == "gpu" and user["gpu_hogger"]:
                vram_gb = rng.uniform(2, 10)              # full 80GB GPU, tiny use
                util = rng.randint(3, 30)
            elif state == "OUT_OF_MEMORY":
                vram_gb, util = gpu_cap_gb, rng.randint(40, 100)
            else:
                vram_gb = gpu_cap_gb * rng.betavariate(5, 2)
                util = int(100 * rng.betavariate(5, 2))
            tres_usage = f"gres/gpumem={int(vram_gb * 1024)}M,gres/gpuutil={util}"

    exit_code = {
        "COMPLETED": "0:0",
        "FAILED": f"{rng.choice([1, 1, 1, 2, 127, 137])}:0",
        "TIMEOUT": "0:0",
        "CANCELLED": "0:0",
        "OUT_OF_MEMORY": "0:125",
        "NODE_FAIL": "1:0",
    }[state]
    # real sacct shows who cancelled it
    state_str = f"CANCELLED by {rng.randint(10000, 19999)}" if state == "CANCELLED" else state

    return dict(
        submit=submit,
        row=[
            None,  # JobID filled after sorting by submit time
            user["name"], user["account"], partition, qos,
            fmt_ts(submit), start_str, fmt_ts(end),
            fmt_duration(elapsed_s), fmt_duration(limit_s),
            str(nnodes), str(ncpus), f"{mem_gb}G", alloc, state_str, exit_code,
            total_cpu, max_rss, tres_usage,
        ],
        partition=partition,
        state=state,
        cpu_hours=elapsed_s * ncpus / 3600,
        # MIG slice = fraction of a full GPU (e.g. 3g.40gb = 3/7)
        gpu_equiv_hours=elapsed_s / 3600 * (
            int(profile[0]) / 7 if partition == "mig" else ngpu
        ),
    )


def write_lines(path, header, rows, use_gzip):
    path = path + (".gz" if use_gzip else "")
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    opener = gzip.open if use_gzip else open
    with opener(path, "wt", newline="\n") as f:
        f.write("|".join(header) + "\n")
        for r in rows:
            f.write("|".join(r) + "\n")
    return path


def main():
    ap = argparse.ArgumentParser(description="Generate synthetic Slurm accounting data.")
    ap.add_argument("--seed", type=int, default=None,
                    help="random seed (default: 42 + days since 2026-09-01)")
    ap.add_argument("--start", default=None, help="first submit day, YYYY-MM-DD (default 2026-09-01)")
    ap.add_argument("--days", type=int, default=None, help="number of days (default 91)")
    ap.add_argument("--outdir", default="data", help="output directory (default data/)")
    ap.add_argument("--gzip", action="store_true", help="gzip the output files")
    args = ap.parse_args()

    global START_DATE, DAYS
    if args.start:
        START_DATE = datetime.strptime(args.start, "%Y-%m-%d")
    if args.days:
        DAYS = args.days
    offset = (START_DATE - BASE_DATE).days
    daily = offset > 0
    seed = args.seed if args.seed is not None else 42 + offset
    jobid_base = 1_000_000 + 10_000 * offset if daily else 1_000_000

    rng = random.Random(seed)
    users, idle_users, active_accounts, idle_accounts = build_population(rng)
    hours = DAYS * 24
    budgets = {
        "cpu": CLUSTER_CPU_CORES * hours * TARGET_CPU_UTIL,
        "gpu": CLUSTER_GPUS * hours * TARGET_GPU_UTIL,
    }
    # GPU-heavy users submit more to the GPU side, CPU-heavy users to the CPU side
    side_weights = {
        "cpu": [u["activity"] * (1.2 - u["gpu_affinity"]) for u in users],
        "gpu": [u["activity"] * (0.2 + u["gpu_affinity"]) for u in users],
    }
    jobs, used = [], {}
    for side in ("cpu", "gpu"):
        key = "cpu_hours" if side == "cpu" else "gpu_equiv_hours"
        used[side] = 0.0
        while used[side] < budgets[side]:
            user = rng.choices(users, weights=side_weights[side], k=1)[0]
            job = make_job(rng, user, side)
            jobs.append(job)
            used[side] += job[key]
    jobs.sort(key=lambda j: j["submit"])
    for i, job in enumerate(jobs):
        job["row"][0] = str(jobid_base + i)

    prefix = f"sacct_daily_{START_DATE:%Y-%m-%d}" if daily else "sacct_synthetic"
    jobs_path = write_lines(
        os.path.join(args.outdir, f"{prefix}.txt"), HEADER, (j["row"] for j in jobs), args.gzip
    )
    if daily:
        print(f"Wrote {len(jobs):,} jobs to {jobs_path} "
              f"(JobIDs {jobid_base:,}-{jobid_base + len(jobs) - 1:,}, seed {seed})")
        return

    roster = [
        [CLUSTER, u["account"], u["name"], str(rng.choice([1, 1, 1, 2, 5])), "normal"]
        for u in users + idle_users
    ]
    roster.sort(key=lambda r: (r[1], r[2]))
    assoc_path = write_lines(
        os.path.join(args.outdir, "sacctmgr_assoc.txt"), ASSOC_HEADER, roster, args.gzip
    )

    # Summary = the numbers you'll check Snowflake against later
    print(f"Wrote {len(jobs):,} jobs to {jobs_path} ({os.path.getsize(jobs_path) / 1e6:.1f} MB)")
    print(f"Wrote {len(roster):,} roster rows to {assoc_path}")
    print("Date range:", fmt_ts(jobs[0]["submit"]), "->", fmt_ts(jobs[-1]["submit"]))
    print(f"Cluster: {CLUSTER_CPU_CORES:,} cores @ {used['cpu'] / (CLUSTER_CPU_CORES * hours):.0%} | "
          f"{CLUSTER_GPUS} GPUs @ {used['gpu'] / (CLUSTER_GPUS * hours):.0%} (GPU-equivalent)")
    job_users = {j["row"][1] for j in jobs}
    job_accounts = {j["row"][2] for j in jobs}
    roster_users = {r[2] for r in roster}
    roster_accounts = {r[1] for r in roster}
    print(f"Users with jobs: {len(job_users)}  |  idle users (no jobs): {len(roster_users - job_users)}")
    print(f"Accounts with jobs: {len(job_accounts)}  |  idle accounts (no jobs): {len(roster_accounts - job_accounts)}")
    for label, key in (("partition", "partition"), ("state", "state")):
        counts = Counter(j[key] for j in jobs)
        print(f"\nJobs by {label}:")
        for k, v in counts.most_common():
            print(f"  {k:<15} {v:>8,}  ({v / len(jobs):.1%})")


if __name__ == "__main__":
    main()
