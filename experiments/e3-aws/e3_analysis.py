import json
from pathlib import Path
import pandas as pd
import matplotlib.pyplot as plt

# locust runs
LOCAL = Path("results/local")
# results for repo
OUT = Path("results/e3")

# aws runs
TTLS = [("ttl0", 0), ("ttl1s", 1), ("ttl10s", 10), ("ttl60s", 60)]
LOADS = ["normal", "rush"]

# for charts
TTL_ORDER = [0, 1, 10, 60]
TTL_LABELS = ["no cache", "1s", "10s", "60s"]

# colors for each
SERIES = {
    "normal": ("normal (60 users)", "cornflowerblue"),
    "rush": ("rush (180 users)", "orange"),
}

def plot_tradeoff(df):
    fig, (ax_reads, ax_fail) = plt.subplots(1, 2, figsize=(12, 6))
    x = range(len(TTL_ORDER))

    for load, (label, color) in SERIES.items():
        run = df[df["load"] == load].set_index("ttl_s").loc[TTL_ORDER]
        ax_reads.plot(x, run["store_reads"], marker="o", linewidth=2, color=color, label=label)
        ax_fail.plot(x, run["failed_click_pct"], marker="o", linewidth=2, color=color, label=label)

    ax_reads.set_yscale("log")
    ax_reads.set_ylabel("dynamodb reads per 3-minute run (log scale)")
    ax_reads.set_title("database load")
    ax_fail.set_ylabel("holds that found the slot already taken (%)")
    ax_fail.set_title("failed clicks")

    for ax in (ax_reads, ax_fail):
        ax.grid(axis="y", color="whitesmoke", linewidth=0.8)
        ax.spines[["top", "right"]].set_visible(False)
        ax.set_xticks(range(len(TTL_ORDER)), TTL_LABELS)
        ax.set_xlabel("cache TTL")
    ax_fail.legend(frameon=False)

    fig.suptitle("e3: database load and failed clicks by cache TTL")
    fig.tight_layout()
    fig.savefig(OUT / "e3_fig1_tradeoff.png", dpi=200)


def latest_run(name):
    """
    newest folder for a run name
    """
    folders = sorted(LOCAL.glob(f"{name}-*"))
    if not folders:
        raise SystemExit(f"no run folder for {name}")
    return folders[-1]


def list_stats(folder):
    """
    request count, median, p99 for the slot-list route
    """
    stats = pd.read_csv(folder/"locust_stats.csv")
    row = stats[stats["Name"] == "GET /clinics/[clinic]/slots"].iloc[0]
    return {
        "list_requests": int(row["Request Count"]),
        "list_median_ms": row["50%"],
        "list_p99_ms": row["99%"],
    }

def history_stats(folder):
    """
    holds, failed clicks (which are slots_taken), and the run's time window from the history files
    """
    holds = 0
    slot_taken = 0
    first_start = None
    last_end = None

    for path in (folder / "history").glob("*.jsonl"):
        # open file from path
        with open(path) as f:
            # load lines in json
            for line in f:
                op = json.loads(line)

                # the run's time window covers every request
                if first_start is None or op["start"] < first_start:
                    first_start = op["start"]
                if last_end is None or op["end"] > last_end:
                    last_end = op["end"]
                # count holds and slot taken occurences
                if op["op"] == "hold":
                    holds +=1
                    if op["outcome"] == "slot_taken":
                        slot_taken += 1

    # failed click rate which is the share of holds that found the slot already taken
    if holds > 0:
        failed_click_pct = 100 * slot_taken / holds
    else:
        failed_click_pct = 0

    # nanoseconds to seconds
    start_s = first_start / 1e9
    end_s = last_end / 1e9

    return {
        "holds": holds, 
        "slot_taken": slot_taken, 
        "failed_click_pct": failed_click_pct,
        "start_s": start_s,
        "end_s": end_s
    }

def load_prometheus(path):
    """
    these are the exported counts from prometheus
    """

    with open(path) as f:
        data = json.load(f)

    series = {}
    for s in data["data"]["result"]:
        # hit or miss
        result = s["metric"]["result"]
        series[result] = [(float(timestamp), float(count)) for timestamp, count in s["values"]]

    return series

def cache_counts(series, start_s, end_s):
    """
    total hits and misses during the run's time window
    """

    counts = {}
    for result in ["hit", "miss"]:
        total = 0
        # returns empty list if series is missing
        for timestamp, count, in series.get(result, []):
            # look a little past the end because each value covers 30 sec before t
            if start_s <= timestamp <= end_s + 60:
                total += count
        counts[result] = round(total)

    return counts

if __name__ == "__main__":
    series = load_prometheus(OUT / "prometheus_cache_counts.json")
    rows = []
    for load in LOADS:
        for label, ttl in TTLS:
            folder = latest_run(f"E3-{label}-{load}")
            row = {"load": load, "ttl_s": ttl}
            row.update(list_stats(folder))
            hist = history_stats(folder)
            row.update(hist)

            # no cache
            if ttl == 0:
                # every request reads db
                row["hits"] = 0
                row["store_reads"] = row["list_requests"]
            else:
                counts = cache_counts(series, hist["start_s"], hist["end_s"])
                row["hits"] = counts["hit"]
                # a miss is one db read
                row["store_reads"] = counts["miss"]

            row["hit_ratio_pct"] = 100 * row["hits"] / row["list_requests"]
            rows.append(row)

    df = pd.DataFrame(rows)
    df.to_csv(OUT / "e3_summary.csv", index=False)

    cols = ["load", "ttl_s", "list_requests", "store_reads", "hit_ratio_pct", "failed_click_pct", "list_median_ms", 
            "list_p99_ms"]
    print(df[cols].round(1).to_string(index=False))

    # plots
    plot_tradeoff(df)
    print("saved chart to", OUT)

        