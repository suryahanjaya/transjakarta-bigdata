from pathlib import Path
import csv
import matplotlib

# Gunakan backend non-GUI
matplotlib.use("Agg")

import matplotlib.pyplot as plt
import numpy as np



ROOT = Path(__file__).resolve().parents[2]
COMPARISON = ROOT / "Benchmark" / "Comparison"
OUTPUT = COMPARISON / "graphs"

OUTPUT.mkdir(parents=True, exist_ok=True)

# Read benchmark comparison
with open(
    COMPARISON / "final_comparison.csv",
    "r",
    encoding="utf-8-sig"
) as file:
    data = list(csv.DictReader(file))

datasets = ["clean", "10x", "100x"]
operations = ["COUNT", "FILTER", "AGGREGATION"]

systems = {
    "PostgreSQL": "postgresql_seconds",
    "HDFS CSV": "hdfs_csv_seconds",
    "HDFS Parquet": "hdfs_parquet_seconds"
}

# 1. Runtime comparison
for dataset in datasets:
    subset = [
        row for row in data
        if row["dataset"] == dataset
    ]

    x = np.arange(len(operations))
    width = 0.24

    fig, ax = plt.subplots(figsize=(10, 6))

    for i, (system, column) in enumerate(systems.items()):
        values = [
            float(next(
                row[column]
                for row in subset
                if row["operation"] == operation
            ))
            for operation in operations
        ]

        bars = ax.bar(
            x + (i - 1) * width,
            values,
            width,
            label=system
        )

        ax.bar_label(
            bars,
            fmt="%.3f",
            padding=3,
            fontsize=8
        )

    ax.set_title(
        f"Runtime Comparison - {dataset.upper()} Dataset"
    )
    ax.set_xlabel("Operation")
    ax.set_ylabel("Execution Time (seconds)")
    ax.set_xticks(x)
    ax.set_xticklabels(operations)
    ax.legend()
    ax.grid(axis="y", linestyle="--", alpha=0.4)

    fig.tight_layout()
    fig.savefig(
        OUTPUT / f"runtime_{dataset}.png",
        dpi=300,
        bbox_inches="tight"
    )
    plt.close(fig)


# 2. Storage comparison
storage = {
    "PostgreSQL": [33, 336, 3550],
    "HDFS CSV": [9.5, 106.9, 1126.4],
    "HDFS Parquet": [2.7, 22.4, 144]
}

x = np.arange(len(datasets))
width = 0.24

fig, ax = plt.subplots(figsize=(10, 6))

for i, (system, values) in enumerate(storage.items()):
    bars = ax.bar(
        x + (i - 1) * width,
        values,
        width,
        label=system
    )

    ax.bar_label(
        bars,
        fmt="%.1f",
        padding=3,
        fontsize=8
    )

ax.set_title("Storage Size Comparison")
ax.set_xlabel("Dataset Scale")
ax.set_ylabel("Storage Size (MB)")
ax.set_xticks(x)
ax.set_xticklabels(["Clean", "10x", "100x"])
ax.legend()
ax.grid(axis="y", linestyle="--", alpha=0.4)

fig.tight_layout()
fig.savefig(
    OUTPUT / "storage_comparison.png",
    dpi=300,
    bbox_inches="tight"
)
plt.close(fig)


# 3. Parquet speedup against CSV
fig, ax = plt.subplots(figsize=(10, 6))

x = np.arange(len(operations))
width = 0.24

for i, dataset in enumerate(datasets):
    subset = [
        row for row in data
        if row["dataset"] == dataset
    ]

    values = [
        float(next(
            row["csv_vs_parquet_speedup"]
            for row in subset
            if row["operation"] == operation
        ))
        for operation in operations
    ]

    bars = ax.bar(
        x + (i - 1) * width,
        values,
        width,
        label=dataset.upper()
    )

    ax.bar_label(
        bars,
        fmt="%.2fx",
        padding=3,
        fontsize=8
    )

ax.axhline(
    y=1,
    linestyle="--",
    linewidth=1,
    label="Equal Performance"
)

ax.set_title("HDFS Parquet Speedup over CSV")
ax.set_xlabel("Operation")
ax.set_ylabel("Speedup (times)")
ax.set_xticks(x)
ax.set_xticklabels(operations)
ax.legend()
ax.grid(axis="y", linestyle="--", alpha=0.4)

fig.tight_layout()
fig.savefig(
    OUTPUT / "parquet_speedup.png",
    dpi=300,
    bbox_inches="tight"
)
plt.close(fig)


print("All graphs generated successfully.")
print(f"Output directory: {OUTPUT}")

for file in sorted(OUTPUT.glob("*.png")):
    print(file.name)
