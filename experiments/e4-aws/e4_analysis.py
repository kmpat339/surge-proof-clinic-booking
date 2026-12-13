import pandas as pd
import matplotlib.pyplot as plt

RESULTS = "results/e4"
# run file prefix will be the label for each chart
RUNS = {"runA": "autoscaling only", "runB": "autoscaling + waiting room"}
COLORS = {"runA": "orange", "runB": "cornflowerblue"}

# locust row name will be short label for the chart
ENDPOINTS = {
    "GET /clinics/[clinic]/slots": "list slots",
    "POST /holds": "hold",
    "POST /holds/confirm": "confirm",
}

def load_stats(run):
    """
    read a run's locust stats
    """
    stats = pd.read_csv(f"{RESULTS}/{run}_locust_stats.csv")
    return stats.set_index("Name")


def summarize(run):
    stats = load_stats(run)
    row = {"run": RUNS[run]}
    for name, short in ENDPOINTS.items():
        row[f"{short} p50 ms"] = stats.loc[name, "50%"]
        row[f"{short} p95 ms"] = stats.loc[name, "95%"]

    row["confirms"] = stats.loc["POST /holds/confirm", "Request Count"]
    row["failed requests"] = stats.loc["Aggregated", "Failure Count"]

    # only run b has waiting room row
    if "time in waiting room" in stats.index:
        row["wait p50 s"] = stats.loc["time in waiting room", "50%"] / 1000
        row["wait max s"] = stats.loc["time in waiting room", "100%"] / 1000
    else:
        row["wait p50 s"] = 0
        row["wait max s"] = 0
    return row
    

def plot_comparison(df):
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11, 4))
    width = 0.4

    for i, run in enumerate(RUNS):
        row = df.iloc[i]
        # shift bars so they sit sit side by side
        x = [j + (i - 0.5) * width for j in range(len(ENDPOINTS))]
        p50 = [row[f"{short} p50 ms"] for short in ENDPOINTS.values()]
        ax1.bar(x, p50, width, color=COLORS[run], label=RUNS[run])

        counts = [row["confirms"], row["failed requests"]]
        x2 = [j + (i - 0.5) * width for j in range(2)]
        ax2.bar(x2, counts, width, color=COLORS[run], label=RUNS[run])

    ax1.set_xticks(range(len(ENDPOINTS)))
    ax1.set_xticklabels(ENDPOINTS.values())
    ax1.set_yscale("log")
    ax1.set_ylabel("median latency (ms on log scale)")
    ax1.set_title("median latency of booking requests")

    ax2.set_xticks(range(2))
    ax2.set_xticklabels(["confirm requests", "failed requests"])
    ax2.set_ylabel("count in the run")
    ax2.set_title("bookings and failures")

    for ax in (ax1, ax2):
        ax.grid(True, axis="y", linestyle="--", alpha=0.4)
        ax.set_axisbelow(True)
        ax.legend()

    fig.suptitle("e4: 1500 user flash crowd. autoscaling only vs + waiting room")
    fig.tight_layout()
    fig.savefig(f"{RESULTS}/e4_fig1_comparison.png", dpi=150)


def main():
    df = pd.DataFrame([summarize(run) for run in RUNS])
    df.to_csv(f"{RESULTS}/e4_summary.csv", index=False)
    print(df.T) 
    plot_comparison(df)


if __name__ == "__main__":
    main()


