"""Crée un SVG uniquement à partir des lignes SUCCESS mesurées."""

from __future__ import annotations

import csv
from pathlib import Path

RESULTS = Path("benchmarks/results/benchmark_results.csv")
OUTPUT = Path("benchmarks/charts/benchmark_duration.svg")


def main() -> int:
    with RESULTS.open(encoding="utf-8", newline="") as handle:
        rows = [row for row in csv.DictReader(handle) if row["status"] == "SUCCESS" and row["duration_seconds"]]
    if not rows:
        raise RuntimeError("Aucune mesure SUCCESS: graphique non créé")
    values = [float(row["duration_seconds"]) for row in rows]
    maximum = max(values)
    width, left, bar_height = 1050, 370, 28
    height = 70 + len(rows) * 48
    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}">',
        '<rect width="100%" height="100%" fill="#f8fafc"/>',
        '<style>text{font-family:Segoe UI,Arial,sans-serif;fill:#172033}.title{font-size:20px;font-weight:700}.label{font-size:12px}.value{font-size:12px;font-weight:600}</style>',
        '<text x="24" y="32" class="title">Durées de benchmark réellement mesurées</text>',
    ]
    for index, (row, value) in enumerate(zip(rows, values)):
        y = 62 + index * 48
        label = f'{row["worker_count"]}W · {row["stage"]} · {row["input_format"]} · {row["partition_strategy"]}'
        bar_width = max(2.0, (width - left - 90) * value / maximum)
        parts.extend([
            f'<text x="24" y="{y + 19}" class="label">{label}</text>',
            f'<rect x="{left}" y="{y}" width="{bar_width:.1f}" height="{bar_height}" rx="4" fill="#0f766e"/>',
            f'<text x="{left + bar_width + 8:.1f}" y="{y + 19}" class="value">{value:.3f} s</text>',
        ])
    parts.append('</svg>')
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT.write_text("\n".join(parts), encoding="utf-8")
    print({"status": "SUCCESS", "rows": len(rows), "output": str(OUTPUT)})
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
