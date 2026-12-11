"""Paper-ready figures from archived results. No extra deps (stdlib only).

Reads (legacy 10k sample):
  data/metrics_20260904.json      -> match mix + KPIs (exact reconciled counts)
  data/samples/real_10k_settlement.csv -> instrument mix, daily volume, top merchants

Reads (Phase 3/4, under --results-dir):
  phase4/paper_scale_summary.json (or phase4/scale_*.json) -> measured scale
  phase4_ablations.json                                   -> ablation arms
  matcher_phase3.json                                     -> held-out matcher recall
  phase4_pandera_polars.json                              -> validation timing
  benchmark/{stressed,adversarial,realistic}_seed1/metrics.json -> profiles
  (realistic is optional: included only if its metrics.json exists)

Writes (vector SVG, no Metabase chrome):
  docs/fig/fig1_match_mix.svg
  docs/fig/fig2_volume_by_instrument.svg
  docs/fig/fig3_daily_settlement_volume.svg
  docs/fig/fig4_top_merchants_settlement.svg
  docs/fig/fig5_scale_time_rss.svg
  docs/fig/fig6_ablations.svg
  docs/fig/fig7_matcher_phase3_recall.svg
  docs/fig/fig8_validation_timing.svg
  docs/fig/fig9_benchmark_profiles.svg

Missing files/fields skip only that figure with a warning; nothing is
fabricated. Offline figures say so: scores are generator/scorer
consistency, NOT Spark pipeline accuracy.

Usage: python scripts/make_figures.py [--results-dir results] [--out-dir docs/fig]
       (or: make figures)
"""

import argparse
import csv
import json
import sys
from collections import Counter
from pathlib import Path
from xml.sax.saxutils import escape as _esc

ROOT = Path(__file__).resolve().parent.parent
METRICS = ROOT / "data" / "metrics_20260904.json"
SETTLEMENT = ROOT / "data" / "samples" / "real_10k_settlement.csv"
OUT = ROOT / "docs" / "fig"

C_MATCHED = "#E8B93E"
C_FEE = "#7BAF4B"
C_LATE = "#9B7EBD"
C_BAR_A = "#7FBFBF"
C_BAR_B = "#E0787A"
C_PRECISION = "#7FBFBF"
C_RECALL = "#E8B93E"
C_F1 = "#E0787A"
C_REVIEW = "#9B7EBD"
INK = "#2B2B2B"
GREY = "#8A8A8A"
OFFLINE_CAVEAT = "Offline generator/scorer runs: consistency, NOT Spark pipeline accuracy."


def _svg_open(w: int, h: int, title: str) -> list[str]:
    return [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{w}" height="{h}" '
        f'viewBox="0 0 {w} {h}" font-family="Inter, Arial, sans-serif">',
        f"<title>{_esc(title)}</title>",
    ]


def _footer(p: list[str], w: int, h: int, text: str) -> None:
    p.append(
        f'<text x="{w - 12}" y="{h - 10}" font-size="11" fill="{GREY}" '
        f'text-anchor="end">{_esc(text)}</text>'
    )


def _text(
    p: list[str],
    x: float,
    y: float,
    text: object,
    size: int = 13,
    fill: str = INK,
    anchor: str = "start",
    weight: int | None = None,
) -> None:
    weight_attr = f' font-weight="{weight}"' if weight else ""
    p.append(
        f'<text x="{x}" y="{y}" font-size="{size}" fill="{fill}"{weight_attr} '
        f'text-anchor="{anchor}">{_esc(str(text))}</text>'
    )


def _header(p: list[str], title: str, subtitle: str) -> None:
    _text(p, 24, 36, title, 20, INK, weight=700)
    _text(p, 24, 58, subtitle, 13, GREY)


def _legend(p: list[str], items: list[tuple[str, str]], x: int, y: int, step: int = 155) -> None:
    for i, (label, color) in enumerate(items):
        lx = x + i * step
        p.append(f'<rect x="{lx}" y="{y - 11}" width="12" height="12" fill="{color}"/>')
        _text(p, lx + 18, y, label, 12)


def _is_number(value: object) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _warn(message: str) -> None:
    print(f"warning: {message}", file=sys.stderr)


def _load_json(path: Path) -> dict | None:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        _warn(f"skipping figure from {path}: cannot read JSON ({exc})")
        return None
    if not isinstance(data, dict):
        _warn(f"skipping figure from {path}: top-level JSON is not an object")
        return None
    return data


def _display_path(path: Path, results_dir: Path) -> str:
    try:
        return path.relative_to(results_dir.parent).as_posix()
    except ValueError:
        return path.name


def _nested_number(data: object, *keys: str) -> float | None:
    cur: object = data
    for key in keys:
        if not isinstance(cur, dict):
            return None
        cur = cur.get(key)
    return float(cur) if _is_number(cur) else None


def _grouped_bars(
    p: list[str],
    categories: list[str],
    series: list[tuple[str, str, list[float]]],
    *,
    x0: int,
    y0: int,
    plot_h: int,
    group_w: int,
    bar_w: int,
    bar_gap: int,
    y_max: float,
    fmt,
    notes: list[str] | None = None,
) -> None:
    total_w = group_w * len(categories)
    p.append(
        f'<line x1="{x0}" y1="{y0}" x2="{x0 + total_w}" y2="{y0}" '
        f'stroke="{GREY}" stroke-width="1"/>'
    )
    inner_w = len(series) * bar_w + (len(series) - 1) * bar_gap
    for gi, cat in enumerate(categories):
        group_x = x0 + gi * group_w
        start_x = group_x + (group_w - inner_w) // 2
        for si, (_label, color, values) in enumerate(series):
            val = values[gi]
            bh = int(round(val / y_max * plot_h)) if y_max > 0 else 0
            bh = max(0, min(bh, plot_h))
            bx = start_x + si * (bar_w + bar_gap)
            p.append(f'<rect x="{bx}" y="{y0 - bh}" width="{bar_w}" height="{bh}" fill="{color}"/>')
            _text(p, bx + bar_w // 2, y0 - bh - 6, fmt(val), 11, INK, "middle")
        _text(p, group_x + group_w // 2, y0 + 20, cat, 13, INK, "middle")
        if notes and notes[gi]:
            _text(p, group_x + group_w // 2, y0 + 38, notes[gi], 11, GREY, "middle")


def fig1_match_mix(matched: int, fee: int, late: int) -> str:
    w, h = 640, 360
    total = matched + fee + late
    # donut via stroke-dasharray on circles
    cx, cy, r = 200, 170, 95
    circ = 2 * 3.14159265 * r
    segs = [(matched, C_MATCHED), (fee, C_FEE), (late, C_LATE)]
    p = _svg_open(w, h, "Match mix")
    p.append(
        f'<text x="24" y="36" font-size="20" font-weight="700" fill="{INK}">'
        "Match mix — 10k real sample</text>"
    )
    p.append(
        f'<text x="24" y="58" font-size="13" fill="{GREY}">'
        f"n={total:,} deduped settlement rows · batch 2026-09-04</text>"
    )
    offset = 0.0
    for n, col in segs:
        frac = n / total if total else 0.0
        dash = frac * circ
        # rotate -90deg: use stroke-dashoffset and transform
        p.append(
            f'<circle cx="{cx}" cy="{cy}" r="{r}" fill="none" stroke="{col}" '
            f'stroke-width="52" stroke-dasharray="{dash:.1f} {circ - dash:.1f}" '
            f'stroke-dashoffset="{-offset:.1f}" transform="rotate(-90 {cx} {cy})"/>'
        )
        offset += dash
    p.append(
        f'<text x="{cx}" y="{cy - 4}" font-size="30" font-weight="700" '
        f'fill="{INK}" text-anchor="middle">{total:,}</text>'
    )
    p.append(
        f'<text x="{cx}" y="{cy + 18}" font-size="12" fill="{GREY}" '
        'text-anchor="middle">TOTAL</text>'
    )
    labels = [
        ("MATCHED", matched, C_MATCHED),
        ("EXCEPTION_FEE_MISMATCH", fee, C_FEE),
        ("EXCEPTION_LATE_UNRESOLVED", late, C_LATE),
    ]
    y = 120
    for name, n, col in labels:
        pct = 100.0 * n / total if total else 0.0
        p.append(f'<rect x="360" y="{y - 12}" width="14" height="14" fill="{col}"/>')
        p.append(f'<text x="382" y="{y}" font-size="14" fill="{INK}">{name}</text>')
        p.append(
            f'<text x="600" y="{y}" font-size="14" fill="{INK}" '
            f'text-anchor="end">{n:,} · {pct:.2f}%</text>'
        )
        y += 34
    p.append(
        f'<text x="24" y="330" font-size="12" fill="{GREY}">'
        "MATCHED rows reconciled gateway↔settlement within fee tolerance; "
        "LATE = missing webhook past SLA.</text>"
    )
    _footer(p, w, h, "tx-recon · data/metrics_20260904.json")
    p.append("</svg>")
    return "\n".join(p)


def _bars(
    p: list[str],
    items: list[tuple[str, float]],
    x0: int,
    y0: int,
    bw: int,
    gap: int,
    scale: float,
    color: str,
    fmt,
) -> None:
    x = x0
    for name, val in items:
        bh = max(2, int(val * scale))
        p.append(f'<rect x="{x}" y="{y0 - bh}" width="{bw}" height="{bh}" fill="{color}"/>')
        p.append(
            f'<text x="{x + bw // 2}" y="{y0 - bh - 8}" font-size="13" '
            f'fill="{INK}" text-anchor="middle">{_esc(fmt(val))}</text>'
        )
        p.append(
            f'<text x="{x + bw // 2}" y="{y0 + 20}" font-size="13" '
            f'fill="{INK}" text-anchor="middle">{_esc(name)}</text>'
        )
        x += bw + gap


def fig2_volume(inst_counts: Counter, inst_rupees: dict) -> str:
    w, h = 640, 380
    p = _svg_open(w, h, "Volume by instrument")
    p.append(
        f'<text x="24" y="36" font-size="20" font-weight="700" fill="{INK}">'
        "Volume by instrument — settlement sample</text>"
    )
    p.append(
        f'<text x="24" y="58" font-size="13" fill="{GREY}">'
        "10,000 settlement rows · real card_type mapping (only 2 methods exist)</text>"
    )
    y0 = 300
    items_n = sorted(inst_counts.items(), key=lambda kv: -kv[1])
    max_n = max(inst_counts.values(), default=1)
    _bars(p, items_n, 80, y0, 110, 120, 200 / max_n, C_BAR_A, lambda v: f"{int(v):,}")
    p.append(f'<text x="24" y="150" font-size="12" fill="{GREY}">rows</text>')
    # rupees line under
    y = 340
    parts = " · ".join(
        f"{_esc(str(k))}: Rs {v:,.0f}"
        for k, v in sorted(inst_rupees.items(), key=lambda kv: -kv[1])
    )
    p.append(f'<text x="24" y="{y}" font-size="13" fill="{INK}">{parts}</text>')
    _footer(p, w, h, "tx-recon · data/samples/real_10k_settlement.csv")
    p.append("</svg>")
    return "\n".join(p)


def fig3_daily(day_counts: Counter, day_rupees: dict) -> str:
    w, h = 640, 380
    p = _svg_open(w, h, "Daily settlement volume")
    p.append(
        f'<text x="24" y="36" font-size="20" font-weight="700" fill="{INK}">'
        "Daily settlement volume — sample window</text>"
    )
    days = sorted(day_counts)
    rng = f"{_esc(days[0])} → {_esc(days[-1])}" if days else "no rows"
    p.append(
        f'<text x="24" y="58" font-size="13" fill="{GREY}">'
        f"{rng} · {sum(day_counts.values()):,} rows</text>"
    )
    y0 = 300
    items = [(d, day_counts[d]) for d in days]
    _bars(
        p,
        [(d[5:], v) for d, v in items],
        60,
        y0,
        90,
        40,
        200 / max(day_counts.values(), default=1),
        C_BAR_B,
        lambda v: f"{int(v):,}",
    )
    p.append(
        f'<text x="24" y="340" font-size="13" fill="{INK}">'
        + " · ".join(f"{_esc(d)}: Rs {day_rupees[d]:,.0f}" for d in days)
        + "</text>"
    )
    _footer(p, w, h, "tx-recon · data/samples/real_10k_settlement.csv")
    p.append("</svg>")
    return "\n".join(p)


def fig4_top_merchants(top: list[tuple[str, int]]) -> str:
    w, h = 640, 400
    p = _svg_open(w, h, "Top merchants by settlement rows")
    p.append(
        f'<text x="24" y="36" font-size="20" font-weight="700" fill="{INK}">'
        "Top merchants — settlement rows (worklist proxy)</text>"
    )
    p.append(
        f'<text x="24" y="58" font-size="13" fill="{GREY}">'
        "Fee-mismatch table needs reconciled output; this shows where volume sits.</text>"
    )
    max_n = top[0][1] if top else 1
    y = 92
    for mid, n in top:
        bw = int(380 * n / max_n)
        p.append(f'<text x="24" y="{y + 14}" font-size="13" fill="{INK}">{_esc(str(mid))}</text>')
        p.append(f'<rect x="120" y="{y}" width="{bw}" height="20" fill="{C_BAR_A}"/>')
        p.append(f'<text x="{130 + bw}" y="{y + 15}" font-size="13" fill="{INK}">{n}</text>')
        y += 30
    _footer(p, w, h, "tx-recon · data/samples/real_10k_settlement.csv")
    p.append("</svg>")
    return "\n".join(p)


def _n_label(n: float) -> str:
    iv = int(n)
    if iv >= 1_000_000 and iv % 1_000_000 == 0:
        return f"{iv // 1_000_000}M"
    if iv >= 1_000 and iv % 1_000 == 0:
        return f"{iv // 1_000}k"
    return f"{iv:,}"


def _scale_panel(
    p: list[str],
    x0: int,
    values: list[float],
    fps: list[float],
    labels: list[str],
    *,
    title: str,
    axis_label: str,
    fmt,
    color: str,
) -> None:
    y0, plot_h, group_w, bar_w = 340, 180, 100, 56
    y_max = max(values) * 1.15 if values else 1.0
    _text(p, x0, 138, title, 14, INK, weight=700)
    _text(p, x0, 156, axis_label, 12, GREY)
    p.append(
        f'<line x1="{x0}" y1="{y0}" x2="{x0 + group_w * len(values)}" y2="{y0}" '
        f'stroke="{GREY}" stroke-width="1"/>'
    )
    for i, val in enumerate(values):
        bh = int(round(val / y_max * plot_h)) if y_max > 0 else 0
        bx = x0 + i * group_w + (group_w - bar_w) // 2
        p.append(f'<rect x="{bx}" y="{y0 - bh}" width="{bar_w}" height="{bh}" fill="{color}"/>')
        _text(p, bx + bar_w // 2, y0 - bh - 6, fmt(val), 12, INK, "middle")
        _text(p, bx + bar_w // 2, y0 + 20, labels[i], 13, INK, "middle")
        _text(p, bx + bar_w // 2, y0 + 38, f"FP {int(fps[i]):,}", 11, GREY, "middle")


def fig5_scale_time_rss(measured: list[dict], source: str) -> str:
    if not measured:
        raise ValueError("no measured scale rows")
    w, h = 760, 470
    p = _svg_open(w, h, "Measured scale: total time and peak RSS vs n")
    _header(
        p,
        "Measured scale: total time and peak RSS vs n",
        "All plotted values measured, none extrapolated",
    )
    labels = [_n_label(row["n"]) for row in measured]
    fps = [row["false_promotions"] for row in measured]
    _scale_panel(
        p,
        70,
        [row["total_seconds"] for row in measured],
        fps,
        labels,
        title="Total time",
        axis_label="total_seconds (s)",
        fmt=lambda v: f"{v:,.1f}",
        color=C_BAR_A,
    )
    _scale_panel(
        p,
        400,
        [row["peak_rss_mb"] for row in measured],
        fps,
        labels,
        title="Peak RSS",
        axis_label="peak RSS (MB)",
        fmt=lambda v: f"{v:,.1f}",
        color=C_BAR_B,
    )
    _text(p, 70, 398, "rows (n)", 12, GREY)
    _text(p, 24, h - 26, OFFLINE_CAVEAT, 11, GREY)
    _footer(p, w, h, f"Source: {source}")
    p.append("</svg>")
    return "\n".join(p)


def fig6_ablations(data: dict, source: str) -> str:
    arms = data.get("arms")
    if not isinstance(arms, dict) or not arms:
        raise ValueError("field 'arms' missing or empty")
    known = ["a_exact_only", "b_bank_fuzzy", "c_rules_promotion", "d_logistic_promotion"]
    labels_map = {
        "a_exact_only": "exact-only",
        "b_bank_fuzzy": "+bank-fuzzy",
        "c_rules_promotion": "+rules",
        "d_logistic_promotion": "+logistic",
    }
    ordered = [k for k in known if k in arms] + sorted(k for k in arms if k not in known)
    series_data: list[tuple[str, str, list[float]]] = [
        ("precision", C_PRECISION, []),
        ("recall", C_RECALL, []),
        ("f1", C_F1, []),
    ]
    notes: list[str] = []
    for key in ordered:
        arm = arms[key]
        for idx, field in enumerate(("precision", "recall", "f1")):
            val = _nested_number(arm, field)
            if val is None:
                raise ValueError(f"arm {key!r} missing numeric '{field}'")
            series_data[idx][2].append(val)
        fp = _nested_number(arm, "false_promotions")
        if fp is None:
            fp = _nested_number(arm, "fp")
        notes.append(f"FP {int(fp):,}" if fp is not None else "")
    parts: list[str] = []
    dataset = data.get("dataset") if isinstance(data.get("dataset"), dict) else {}
    if _is_number(dataset.get("n")):
        parts.append(f"n={int(dataset['n']):,}")
    if _is_number(dataset.get("seed")):
        parts.append(f"seed {int(dataset['seed'])}")
    if isinstance(dataset.get("profile"), str):
        parts.append(str(dataset["profile"]))
    subtitle = " · ".join(parts) if parts else "ablation arms (from source JSON)"
    w, h = 760, 470
    p = _svg_open(w, h, "Phase 4 ablations: precision / recall / F1 by arm")
    _header(p, "Phase 4 ablations: precision / recall / F1 by arm", subtitle)
    _legend(p, [(name, color) for name, color, _ in series_data], 24, 102)
    _text(p, 70, 132, "score (0-1)", 12, GREY)
    categories = [labels_map.get(k, k) for k in ordered]
    _grouped_bars(
        p,
        categories,
        series_data,
        x0=70,
        y0=350,
        plot_h=190,
        group_w=155,
        bar_w=38,
        bar_gap=6,
        y_max=1.0,
        fmt=lambda v: f"{v:.4f}",
        notes=notes,
    )
    _text(p, 70, 408, "arm", 12, GREY)
    _text(p, 24, h - 26, OFFLINE_CAVEAT, 11, GREY)
    _footer(p, w, h, f"Source: {source}")
    p.append("</svg>")
    return "\n".join(p)


def fig7_matcher_phase3(data: dict, source: str) -> str:
    config = data.get("config") if isinstance(data.get("config"), dict) else {}
    groups: list[tuple[str, float, float, float]] = []

    def _pool_block(block: object, label: str) -> None:
        if not isinstance(block, dict):
            return
        exact = _nested_number(block, "exact_only_candidate_rows", "recall")
        rules = _nested_number(block, "rules_at_target_precision", "recall")
        logistic = _nested_number(block, "logistic_frozen", "recall")
        if exact is None or rules is None or logistic is None:
            raise ValueError(f"pooled block {label!r} missing a numeric recall")
        groups.append((label, exact, rules, logistic))

    heldout_seeds = config.get("heldout_seeds")
    if isinstance(heldout_seeds, list) and heldout_seeds:
        heldout_label = "Held-out seeds " + ", ".join(str(s) for s in heldout_seeds) + " (pooled)"
    else:
        heldout_label = "Held-out seeds (pooled)"
    _pool_block(data.get("pooled_seeds_5_7"), heldout_label)
    unseen_seed = config.get("unseen_seed")
    unseen_label = (
        f"Unseen merchants (seed {int(unseen_seed)})"
        if _is_number(unseen_seed)
        else "Unseen merchants"
    )
    _pool_block(data.get("pooled_unseen_merchants"), unseen_label)
    if not groups:
        raise ValueError("no pooled held-out/unseen blocks present")
    parts = ["candidate-level recall"]
    if _is_number(config.get("n_per_seed")):
        parts.append(f"n={int(config['n_per_seed']):,} per seed")
    w, h = 760, 470
    p = _svg_open(w, h, "Phase 3 matcher: held-out recall")
    _header(p, "Phase 3 matcher: held-out recall", " · ".join(parts))
    series_data: list[tuple[str, str, list[float]]] = [
        ("exact-only", C_PRECISION, [g[1] for g in groups]),
        ("rules", C_RECALL, [g[2] for g in groups]),
        ("logistic", C_F1, [g[3] for g in groups]),
    ]
    _legend(p, [(name, color) for name, color, _ in series_data], 24, 84)
    kill_gate = data.get("kill_gate")
    if isinstance(kill_gate, dict):
        annotation = (
            "kill gate: logistic <= rules — not enabled"
            if kill_gate.get("triggered") is True
            else "kill gate: not triggered (source JSON)"
        )
        _text(p, 24, 108, annotation, 13, C_BAR_B, weight=700)
    _text(p, 70, 132, "recall (0-1)", 12, GREY)
    _grouped_bars(
        p,
        [g[0] for g in groups],
        series_data,
        x0=80,
        y0=340,
        plot_h=190,
        group_w=300,
        bar_w=64,
        bar_gap=10,
        y_max=1.0,
        fmt=lambda v: f"{v:.6f}",
    )
    _text(p, 24, h - 26, OFFLINE_CAVEAT, 11, GREY)
    _footer(p, w, h, f"Source: {source}")
    p.append("</svg>")
    return "\n".join(p)


def fig8_validation_timing(data: dict, source: str) -> str:
    pandas_rps = _nested_number(data, "pandas_pandera", "rows_per_sec")
    polars_rps = _nested_number(data, "polars_pandera", "rows_per_sec")
    if pandas_rps is None or polars_rps is None:
        raise ValueError("missing pandas_pandera/polars_pandera rows_per_sec")
    parts = ["rows/s (higher is better)"]
    if _is_number(data.get("rows_timed_valid")):
        parts.append(f"{int(data['rows_timed_valid']):,} schema-valid rows timed")
    w, h = 760, 460
    p = _svg_open(w, h, "Validation timing: pandera rows/s")
    _header(p, "Validation timing: pandera rows/s", " · ".join(parts))
    speedup = data.get("speedup_polars_vs_pandas_median")
    if _is_number(speedup):
        _text(p, 24, 84, f"{speedup:.2f}x speedup (polars vs pandas)", 13, C_BAR_B, weight=700)
    items = [
        ("pandera/pandas", pandas_rps, C_BAR_A),
        ("pandera/polars", polars_rps, C_MATCHED),
    ]
    y0, plot_h = 340, 190
    y_max = max(v for _, v, _ in items) * 1.15
    _text(p, 120, 130, "rows/s", 12, GREY)
    p.append(f'<line x1="120" y1="{y0}" x2="640" y2="{y0}" stroke="{GREY}" stroke-width="1"/>')
    for i, (label, val, color) in enumerate(items):
        bh = int(round(val / y_max * plot_h)) if y_max > 0 else 0
        bx = 160 + i * 260
        p.append(f'<rect x="{bx}" y="{y0 - bh}" width="120" height="{bh}" fill="{color}"/>')
        _text(p, bx + 60, y0 - bh - 8, f"{int(round(val)):,}", 14, INK, "middle", weight=700)
        _text(p, bx + 60, y0 + 22, label, 13, INK, "middle")
    _text(
        p,
        24,
        h - 26,
        "Validation timing on schema-valid rows; not a pipeline accuracy score.",
        11,
        GREY,
    )
    _footer(p, w, h, f"Source: {source}")
    p.append("</svg>")
    return "\n".join(p)


def fig9_benchmark_profiles(profiles: list[tuple[str, dict, str]], source: str) -> str:
    if not profiles:
        raise ValueError("no profiles supplied")
    series_data: list[tuple[str, str, list[float]]] = [
        ("precision", C_PRECISION, []),
        ("recall", C_RECALL, []),
        ("f1", C_F1, []),
        ("review_rate", C_REVIEW, []),
    ]
    for _label, metrics, _note in profiles:
        for idx, field in enumerate(("precision", "recall", "f1", "review_rate")):
            val = metrics.get(field)
            if not _is_number(val):
                raise ValueError(f"profile missing numeric '{field}'")
            series_data[idx][2].append(float(val))
    evaluator = profiles[0][1].get("evaluator")
    subtitle = (
        f"evaluator: {evaluator}"
        if isinstance(evaluator, str)
        else "offline exact-reference scorer"
    )
    w, h = 760, 470
    p = _svg_open(w, h, "Offline benchmark profiles: scores and review rate")
    _header(p, "Offline benchmark profiles: scores and review rate", subtitle)
    _legend(p, [(name, color) for name, color, _ in series_data], 24, 102, step=150)
    _text(p, 70, 132, "rate (0-1)", 12, GREY)
    _grouped_bars(
        p,
        [label for label, _, _ in profiles],
        series_data,
        x0=70,
        y0=350,
        plot_h=190,
        group_w=200,
        bar_w=36,
        bar_gap=5,
        y_max=1.0,
        fmt=lambda v: f"{v:.4f}",
        notes=[note for _, _, note in profiles],
    )
    _text(p, 24, h - 26, OFFLINE_CAVEAT, 11, GREY)
    _footer(p, w, h, f"Source: {source}")
    p.append("</svg>")
    return "\n".join(p)


def _generate_legacy(out_dir: Path) -> list[Path]:
    try:
        counts = json.loads(METRICS.read_text(encoding="utf-8"))["counts"]
        matched = counts["MATCHED"]
        fee = counts["EXCEPTION_FEE_MISMATCH"]
        late = counts["EXCEPTION_LATE_UNRESOLVED"]
        inst_counts: Counter = Counter()
        inst_rupees: dict = {}
        day_counts: Counter = Counter()
        day_rupees: dict = {}
        merch: Counter = Counter()
        with SETTLEMENT.open(newline="", encoding="utf-8") as fh:
            for row in csv.DictReader(fh):
                inst = row["instrument_type"]
                day = row["settlement_date"]
                gross = int(row["gross_amount_paise"]) / 100.0
                inst_counts[inst] += 1
                inst_rupees[inst] = inst_rupees.get(inst, 0.0) + gross
                day_counts[day] += 1
                day_rupees[day] = day_rupees.get(day, 0.0) + gross
                merch[row["merchant_id"]] += 1
    except (OSError, KeyError, TypeError, ValueError) as exc:
        _warn(f"skipping legacy figures fig1-fig4: {exc}")
        return []
    written: list[Path] = []
    for name, svg in (
        ("fig1_match_mix.svg", fig1_match_mix(matched, fee, late)),
        ("fig2_volume_by_instrument.svg", fig2_volume(inst_counts, inst_rupees)),
        ("fig3_daily_settlement_volume.svg", fig3_daily(day_counts, day_rupees)),
        ("fig4_top_merchants_settlement.svg", fig4_top_merchants(merch.most_common(10))),
    ):
        path = out_dir / name
        path.write_text(svg, encoding="utf-8")
        written.append(path)
    total = matched + fee + late
    print(
        f"mix {matched}/{fee}/{late} on {total} ({100.0 * matched / total if total else 0:.2f}% matched)"
    )
    print(f"instruments {dict(inst_counts)}")
    return written


def _scale_row(raw: object) -> dict | None:
    if not isinstance(raw, dict):
        return None
    if raw.get("extrapolated_not_measured") is True:
        return None
    n = raw.get("n")
    rss = raw.get("peak_rss_mb")
    total = raw.get("total_seconds")
    if not _is_number(total):
        parts = [raw.get(k) for k in ("gen_seconds", "write_seconds", "score_seconds")]
        if not all(_is_number(v) for v in parts):
            return None
        total = sum(float(v) for v in parts)
    metrics = raw.get("metrics") if isinstance(raw.get("metrics"), dict) else {}
    fp = metrics.get("false_promotions", metrics.get("fp"))
    if not _is_number(n) or not _is_number(rss) or not _is_number(fp):
        return None
    return {
        "n": float(n),
        "total_seconds": float(total),
        "peak_rss_mb": float(rss),
        "false_promotions": float(fp),
    }


def _build_scale(results_dir: Path) -> tuple[str, str] | None:
    summary_path = results_dir / "phase4" / "paper_scale_summary.json"
    rows: list[dict] = []
    source_paths: list[Path] = []
    if summary_path.exists():
        data = _load_json(summary_path)
        if data is None:
            return None
        measured = data.get("measured")
        if not isinstance(measured, list) or not measured:
            _warn(f"skipping fig5_scale_time_rss.svg: no 'measured' rows in {summary_path}")
            return None
        source_paths = [summary_path]
        for raw in measured:
            row = _scale_row(raw)
            if row is None:
                _warn(f"skipping a scale row in {summary_path}: missing/non-numeric field")
            else:
                rows.append(row)
    else:
        phase4_dir = results_dir / "phase4"
        files = sorted(phase4_dir.glob("scale_*.json")) if phase4_dir.is_dir() else []
        for path in files:
            if path.name == "paper_scale_summary.json":
                continue
            data = _load_json(path)
            if data is None:
                continue
            row = _scale_row(data)
            if row is None:
                _warn(f"skipping a scale row in {path}: missing/non-numeric field")
            else:
                rows.append(row)
                source_paths.append(path)
    if not rows:
        _warn("skipping fig5_scale_time_rss.svg: no usable scale rows found")
        return None
    rows.sort(key=lambda r: r["n"])
    source = ", ".join(_display_path(p, results_dir) for p in source_paths)
    return "fig5_scale_time_rss.svg", fig5_scale_time_rss(rows, source)


def _build_ablations(results_dir: Path) -> tuple[str, str] | None:
    path = results_dir / "phase4_ablations.json"
    if not path.exists():
        _warn(f"skipping fig6_ablations.svg: {path} not found")
        return None
    data = _load_json(path)
    if data is None:
        return None
    return "fig6_ablations.svg", fig6_ablations(data, _display_path(path, results_dir))


def _build_matcher(results_dir: Path) -> tuple[str, str] | None:
    path = results_dir / "matcher_phase3.json"
    if not path.exists():
        _warn(f"skipping fig7_matcher_phase3_recall.svg: {path} not found")
        return None
    data = _load_json(path)
    if data is None:
        return None
    return "fig7_matcher_phase3_recall.svg", fig7_matcher_phase3(
        data, _display_path(path, results_dir)
    )


def _build_validation(results_dir: Path) -> tuple[str, str] | None:
    path = results_dir / "phase4_pandera_polars.json"
    if not path.exists():
        _warn(f"skipping fig8_validation_timing.svg: {path} not found")
        return None
    data = _load_json(path)
    if data is None:
        return None
    return "fig8_validation_timing.svg", fig8_validation_timing(
        data, _display_path(path, results_dir)
    )


def _build_profiles(results_dir: Path) -> tuple[str, str] | None:
    profiles: list[tuple[str, dict, str]] = []
    source_paths: list[Path] = []
    for hint, rel in (
        ("stressed", "benchmark/stressed_seed1/metrics.json"),
        ("adversarial", "benchmark/adversarial_seed1/metrics.json"),
        ("realistic", "benchmark/realistic_seed1/metrics.json"),
    ):
        path = results_dir / rel
        if not path.exists():
            continue
        data = _load_json(path)
        if data is None:
            continue
        if any(not _is_number(data.get(f)) for f in ("precision", "recall", "f1", "review_rate")):
            _warn(f"skipping profile {path}: missing/non-numeric precision/recall/f1/review_rate")
            continue
        config = data.get("config") if isinstance(data.get("config"), dict) else {}
        label = config.get("profile") if isinstance(config.get("profile"), str) else hint
        note_parts: list[str] = []
        if _is_number(config.get("n")):
            note_parts.append(f"n={int(config['n']):,}")
        if _is_number(config.get("seed")):
            note_parts.append(f"seed {int(config['seed'])}")
        profiles.append((label, data, " ".join(note_parts)))
        source_paths.append(path)
    if not profiles:
        _warn("skipping fig9_benchmark_profiles.svg: no usable benchmark profile metrics found")
        return None
    source = ", ".join(_display_path(p, results_dir) for p in source_paths)
    return "fig9_benchmark_profiles.svg", fig9_benchmark_profiles(profiles, source)


def generate_figures(
    results_dir: Path | str, out_dir: Path | str, *, include_legacy: bool = True
) -> list[Path]:
    """Regenerate every figure; a bad/missing source skips only its figure."""
    results_path = Path(results_dir)
    out_path = Path(out_dir)
    out_path.mkdir(parents=True, exist_ok=True)
    written: list[Path] = []
    if include_legacy:
        written.extend(_generate_legacy(out_path))
    builders = (
        ("fig5_scale_time_rss.svg", _build_scale),
        ("fig6_ablations.svg", _build_ablations),
        ("fig7_matcher_phase3_recall.svg", _build_matcher),
        ("fig8_validation_timing.svg", _build_validation),
        ("fig9_benchmark_profiles.svg", _build_profiles),
    )
    for filename, builder in builders:
        try:
            built = builder(results_path)
        except (KeyError, TypeError, ValueError, OSError) as exc:
            _warn(f"skipping {filename}: {exc}")
            continue
        if built is None:
            continue
        path = out_path / built[0]
        path.write_text(built[1], encoding="utf-8")
        written.append(path)
    return written


def _under_root(value: str) -> Path:
    path = Path(value)
    return path if path.is_absolute() else ROOT / path


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Regenerate paper figures from archived result JSONs."
    )
    parser.add_argument("--results-dir", default="results", help="results dir (default: results)")
    parser.add_argument("--out-dir", default="docs/fig", help="output dir (default: docs/fig)")
    args = parser.parse_args(argv)
    out_dir = _under_root(args.out_dir)
    written = generate_figures(_under_root(args.results_dir), out_dir)
    print(f"wrote {len(written)} SVGs -> {out_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
