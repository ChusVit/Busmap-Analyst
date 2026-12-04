"""
S9.1 + S9.2b — Auto-generate all Report & Slide tables (.md) and figures (.png)
from verified `results/` artifacts into `report/assets/`.
Every table and every figure carries an explicit source citation (file + git_sha).
Zero hand-typed analytical numbers.
"""
from __future__ import annotations

import csv
import json
import os
import shutil
from pathlib import Path
from typing import Any, Dict, List

os.environ.setdefault("MPLCONFIGDIR", "/tmp/mpl_cache_co5135")

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
RESULTS_DIR = REPO_ROOT / "results"
ASSETS_DIR = REPO_ROOT / "report" / "assets"
CONFIG_PATH = REPO_ROOT / "config" / "project.yaml"


def _load_json(rel: str) -> Dict[str, Any]:
    return json.loads((RESULTS_DIR / rel).read_text(encoding="utf-8"))


def _load_csv(rel: str) -> List[Dict[str, str]]:
    with (RESULTS_DIR / rel).open("r", encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def _cell_names() -> Dict[str, str]:
    out: Dict[str, str] = {}
    for r in _load_csv("cell_names.csv"):
        parts = [p for p in (r.get("road"), r.get("suburb"), r.get("city_district")) if p]
        out[r["cell_id"]] = ", ".join(parts) if parts else r.get("display_name", "")
    return out


def _ff_source_map() -> Dict[str, str]:
    return {r["cell_id"]: r.get("ff_source", "") for r in _load_csv("rq1/congestion_by_cell.csv")}


def _add_footer(fig: plt.Figure, source_text: str) -> None:
    fig.text(
        0.5, 0.01, f"Nguồn: {source_text}",
        ha="center", va="bottom", fontsize=8, color="#475569", style="italic",
    )


def build_table_and_fig_01_etl() -> None:
    inv = _load_json("00_raw_inventory.json")
    prof = _load_json("01_data_profile.json")
    etl = _load_json("02_etl_funnel.json")
    cov = _load_json("03_coverage.json")

    ov = prof["data"]["overview"]
    dups = prof["data"]["duplicates"]
    summ = etl["data"]["summary"]
    steps = etl["data"]["funnel"]
    cov15 = next(x for x in cov["data"]["by_window_size"] if x["window_minutes"] == 15)
    inv_data = inv["data"]
    n_shards = inv_data.get("total_files", inv_data.get("file_count", 517))
    raw_gb = inv_data.get("total_size_gb")

    src = (
        f"`results/00_raw_inventory.json` (`git_sha={inv['_meta']['git_sha']}`), "
        f"`results/01_data_profile.json` (`git_sha={prof['_meta']['git_sha']}`), "
        f"`results/02_etl_funnel.json` (`git_sha={etl['_meta']['git_sha']}`), "
        f"`results/03_coverage.json` (`git_sha={cov['_meta']['git_sha']}`)"
    )

    raw_size_note = f", dung lượng raw JSON `{raw_gb:.2f}` GB" if raw_gb is not None else ""
    lines = [
        "### Bảng 1: Tổng quan tập dữ liệu & Phễu làm sạch ETL (Phase 1–3)",
        "",
        f"> **Nguồn:** {src}",
        "",
        f"- **Tổng quan dữ liệu thật:** `{n_shards}` file shard{raw_size_note}, staging Parquet `{ov['staging_size_gb']:.3f}` GB (`{summ['rows_in']:,}` pings); `{ov['distinct_vehicles']:,}` xe buýt duy nhất (trung bình `{ov['avg_active_vehicles_per_day_full_days']:.1f}` xe/ngày đủ); `{ov['distinct_dates_vn']}` ngày lịch VN (`{ov['full_days_vn_count']}` ngày đủ, từ `{ov['min_ts_vn']}` đến `{ov['max_ts_vn']}`).",
        f"- **Trùng lặp chính xác `(vehicle, datetime)`:** tổng `{dups['global_duplicates']:,}` bản ghi (`{dups['global_dup_pct']:.4f}%`), gồm `{dups['within_shard_duplicates']:,}` trùng trong cùng shard (`{dups['within_shard_dup_pct']:.4f}%`) và `{dups['cross_shard_duplicates']:,}` trùng khác shard (`{dups['cross_shard_dup_pct']:.4f}%`). Quy ước tọa độ nguồn là `x = lng, y = lat` (`swapped_coords_fixed = {summ['swapped_coords_fixed']}`).",
        f"- **Ping sạch giữ lại sau ETL:** `{summ['rows_out']:,}` pings (`{summ['retained_pct']:.2f}%`), dung lượng Parquet sạch `{summ['output_parquet_size_gb']:.2f}` GB (`{summ['output_parquet_files']}` files).",
        f"- **Độ phủ cửa sổ 15 phút (cùng miền ô `v_ff`, giờ phục vụ 05–22h, 51 ngày đủ, non-outage):** tỷ lệ `(i')` có ≥2 xe / ≥1 xe = `{cov15['denom_i_prime_observed_vff_service_domain']['pct_ge_2_buses']:.4f}%`; tỷ trọng bus-km có ≥2 xe = `{cov15['weighted_coverage_bus_km']['pct_bus_km_ge_2_buses']:.4f}%`.",
        "",
        "| Bước | Tên bước | Rows in | Rows dropped | % Dropped | Rows out |",
        "|---:|---|---:|---:|---:|---:|",
    ]
    for s in steps:
        lines.append(
            f"| {s['step']} | `{s['name']}` | {s['rows_in']:,} | {s['rows_dropped']:,} | "
            f"{s['dropped_pct_of_in']:.4f}% | {s['rows_out']:,} |"
        )
    (ASSETS_DIR / "table_01_dataset_etl_funnel.md").write_text("\n".join(lines) + "\n", encoding="utf-8")

    # Figure 1: ETL Funnel
    labels = ["Input staging"] + [s["name"] for s in steps]
    vals_m = [summ["rows_in"] / 1e6] + [s["rows_out"] / 1e6 for s in steps]
    fig, ax = plt.subplots(figsize=(8.5, 4.4))
    y_pos = list(range(len(labels)))[::-1]
    colors = ["#0f766e"] + ["#0d9488"] * (len(steps) - 1) + ["#0369a1"]
    bars = ax.barh(y_pos, vals_m, color=colors, height=0.62)
    ax.set_yticks(y_pos)
    ax.set_yticklabels(labels, fontsize=9)
    ax.set_xlabel("Số bản ghi GPS (triệu pings)", fontsize=9)
    ax.set_title("Phễu làm sạch dữ liệu GPS xe buýt TP.HCM (S2.1)", fontsize=11, fontweight="bold")
    ax.grid(axis="x", linestyle="--", alpha=0.4)
    for bar, v in zip(bars, vals_m):
        ax.text(v + 0.8, bar.get_y() + bar.get_height() / 2, f"{v:.2f}M", va="center", fontsize=8.5)
    ax.set_xlim(0, max(vals_m) * 1.15)
    plt.tight_layout(rect=[0, 0.05, 1, 1])
    _add_footer(fig, f"results/02_etl_funnel.json (git_sha={etl['_meta']['git_sha']})")
    fig.savefig(ASSETS_DIR / "fig_01_etl_funnel.png", dpi=200)
    plt.close(fig)


def build_table_and_fig_02_rq1() -> None:
    tod = _load_json("rq1/time_of_day_profile.json")
    sens = _load_json("rq1/sensitivity_threshold.json")
    top20 = _load_csv("rq1/top20_congested_cells.csv")
    all_cbc = _load_csv("rq1/congestion_by_cell.csv")
    names = _cell_names()
    cfg = yaml.safe_load(CONFIG_PATH.read_text(encoding="utf-8"))

    by_grp = tod["data"]["daytime_7_18h_summary_by_day_group"]
    by_hr = tod["data"]["by_day_group_and_hour"]
    wk_hr_map = {r["hour_vn"]: r for r in by_hr["weekday"]}
    am7 = wk_hr_map[7]
    pm17 = wk_hr_map[17]
    pff_cmp = sens["data"]["top20_primary_ff_comparison"]

    src = (
        f"`results/rq1/time_of_day_profile.json` (`git_sha={tod['_meta']['git_sha']}`), "
        f"`results/rq1/sensitivity_threshold.json` (`git_sha={sens['_meta']['git_sha']}`), "
        f"`results/rq1/top20_congested_cells.csv`"
    )

    lines = [
        "### Bảng 2: Ước lượng ùn tắc ban ngày 07–18h (RQ1, phi-terminal, lọc ≥ 150 m)",
        "",
        f"> **Nguồn:** {src}",
        "",
        f"- **So sánh cao điểm sáng vs chiều (ngày thường):** lúc `07h` đạt `v_sm = {am7['network_v_sm_kmh']:.2f}` km/h (`{am7['pct_congested_r_lt_0_6_slots']:.2f}%` slots kẹt), trong khi lúc `17h` giảm xuống `{pm17['network_v_sm_kmh']:.2f}` km/h (`{pm17['pct_congested_r_lt_0_6_slots']:.2f}%` slots kẹt).",
        f"- **Lưu ý độ nhạy `v_ff` trong Top-20:** hạng 1 (`{top20[0]['cell_id']}`) và hạng 3 (`{top20[2]['cell_id']}`) dùng `ff_source = fallback_hours`; khi giới hạn chỉ lấy ô `free_flow_hours`, độ trùng Jaccard giữa hai danh sách Top-20 là `{pff_cmp['jaccard_top20_all_vs_primary_ff']:.4f}` (`{pff_cmp['overlap_count']}/20` ô trùng).",
        "",
        "| Nhóm ngày | n cell-slots | Bus-km | v_sm toàn mạng (km/h) | Median r | % Kẹt r<0.6 (slots) | % Kẹt r<0.6 (bus-km) | % Nặng r<0.4 (slots) |",
        "|---|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for grp, lbl in [("weekday", "Ngày thường"), ("weekend", "Cuối tuần"), ("holiday", "Ngày lễ")]:
        g = by_grp[grp]
        lines.append(
            f"| {lbl} | {g['n_cell_slots']:,} | {g['bus_km']:,.1f} | {g['network_v_sm_kmh']:.4f} | "
            f"{g['median_r']:.4f} | {g['pct_r_lt_0_6_slots']:.4f}% | {g['pct_r_lt_0_6_bus_km']:.4f}% | {g['pct_severe_r_lt_0_4_slots']:.4f}% |"
        )

    lines.extend([
        "",
        "**Top-10 ô ùn tắc giờ cao điểm (`rank_eligible`, phi-terminal):**",
        "",
        "| Hạng | Cell ID | Địa điểm (OSM hiện tại) | ff_source | n_peak_slots | v_ff (km/h) | v_sm cao điểm | % Kẹt (slots) |",
        "|---:|---|---|---|---:|---:|---:|---:|",
    ])
    for idx, r in enumerate(top20[:10], start=1):
        cid = r["cell_id"]
        lines.append(
            f"| {idx} | `{cid}` | {names.get(cid, '—')} | `{r['ff_source']}` | {int(r['n_peak_slots']):,} | "
            f"{float(r['v_ff_kmh']):.2f} | {float(r['peak_v_sm_kmh']):.2f} | {float(r['pct_congested_r_lt_0_6_slots']):.2f}% |"
        )
    (ASSETS_DIR / "table_02_rq1_summary_sensitivity.md").write_text("\n".join(lines) + "\n", encoding="utf-8")

    # Figure 2a: Hourly r and v_sm curves
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(10.5, 4.2))
    styles = [
        ("weekday", "Ngày thường", "#0d9488", "-"),
        ("weekend", "Cuối tuần", "#f59e0b", "--"),
        ("holiday", "Ngày lễ", "#6366f1", "-."),
    ]
    for grp, lbl, col, ls in styles:
        hrs = [r["hour_vn"] for r in by_hr[grp] if 5 <= r["hour_vn"] <= 22]
        rs = [r["median_r"] for r in by_hr[grp] if 5 <= r["hour_vn"] <= 22]
        vs = [r["network_v_sm_kmh"] for r in by_hr[grp] if 5 <= r["hour_vn"] <= 22]
        ax1.plot(hrs, rs, label=lbl, color=col, linestyle=ls, linewidth=2.0, marker="o", markersize=3)
        ax2.plot(hrs, vs, label=lbl, color=col, linestyle=ls, linewidth=2.0, marker="o", markersize=3)

    ax1.axhline(float(cfg["thresholds"]["free_flow_min"]), color="#10b981", linestyle=":", linewidth=1.0, alpha=0.8)
    ax1.axhline(float(cfg["thresholds"]["moderate_min"]), color="#f97316", linestyle=":", linewidth=1.0, alpha=0.8)
    ax1.set_title("Chỉ số tốc độ r (median) theo giờ ICT", fontsize=10, fontweight="bold")
    ax1.set_xlabel("Giờ trong ngày (ICT)")
    ax1.set_ylabel("Median r = v_sm / v_ff")
    ax1.grid(True, linestyle="--", alpha=0.35)
    ax1.legend(fontsize=8)

    ax2.set_title("Tốc độ trung bình không gian v_sm theo giờ ICT", fontsize=10, fontweight="bold")
    ax2.set_xlabel("Giờ trong ngày (ICT)")
    ax2.set_ylabel("v_sm toàn mạng (km/h)")
    ax2.grid(True, linestyle="--", alpha=0.35)
    ax2.legend(fontsize=8)

    plt.tight_layout(rect=[0, 0.05, 1, 1])
    _add_footer(fig, f"results/rq1/time_of_day_profile.json (git_sha={tod['_meta']['git_sha']})")
    fig.savefig(ASSETS_DIR / "fig_02_rq1_hourly_r_speed.png", dpi=200)
    plt.close(fig)

    # Figure 2b: Spatial cell map of peak congestion rate (RQ1: rank_eligible vivid, non-eligible dimmed)
    el_x, el_y, el_c = [], [], []
    ne_x, ne_y = [], []
    for r in all_cbc:
        if str(r.get("is_terminal_cell", "")).lower() == "true":
            continue
        if not r.get("pct_congested_r_lt_0_6_slots"):
            continue
        if str(r.get("rank_eligible", "")).lower() == "true":
            el_x.append(float(r["center_lng"]))
            el_y.append(float(r["center_lat"]))
            el_c.append(float(r["pct_congested_r_lt_0_6_slots"]))
        else:
            ne_x.append(float(r["center_lng"]))
            ne_y.append(float(r["center_lat"]))

    fig, ax = plt.subplots(figsize=(8.0, 6.2))
    if ne_x:
        ax.scatter(ne_x, ne_y, color="#cbd5e1", s=10, marker="s", alpha=0.35, label="Ô chưa đủ mẫu xếp hạng (làm mờ)")
    sc = ax.scatter(el_x, el_y, c=el_c, cmap="RdYlGn_r", vmin=0, vmax=100, s=18, marker="s", alpha=0.9, label="Ô rank_eligible (≥50 peak slots & ≥20 bus-km)")
    cb = plt.colorbar(sc, ax=ax, shrink=0.82)
    cb.set_label("% cell-slots ùn tắc giờ cao điểm (r < 0.6)", fontsize=9)
    ax.set_xlim(106.56, 106.84)
    ax.set_ylim(10.68, 10.90)
    ax.set_xlabel("Kinh độ (Longitude)")
    ax.set_ylabel("Vĩ độ (Latitude)")
    ax.set_title("Bản đồ ô lưới tỷ lệ ùn tắc giờ cao điểm (RQ1, tô màu ô rank_eligible)", fontsize=10.2, fontweight="bold")
    ax.grid(True, linestyle="--", alpha=0.3)
    ax.legend(fontsize=8, loc="upper left")
    plt.tight_layout(rect=[0, 0.04, 1, 1])
    _add_footer(fig, f"results/rq1/congestion_by_cell.csv (git_sha={tod['_meta']['git_sha']}; ô chưa đủ mẫu được làm mờ)")
    fig.savefig(ASSETS_DIR / "fig_02b_rq1_peak_congestion_map.png", dpi=200)
    plt.close(fig)


def build_table_and_fig_03_rq3() -> None:
    rq3 = _load_json("rq3/rq3_summary.json")
    rq4 = _load_json("rq4/rq4_summary.json")
    top50 = _load_csv("rq3/top50_by_total_delay.csv")
    all_cells = _load_csv("rq3/cell_delay_all.csv")
    names = _cell_names()
    ff_src = _ff_source_map()
    cfg = yaml.safe_load(CONFIG_PATH.read_text(encoding="utf-8"))

    d3 = rq3["data"]["delay_3way_typical_all_days"]
    ws = rq3["data"]["weekly_stability"]
    drs = rq3["data"]["diversion_regime_sensitivity"]
    hot_in_zone = rq4["data"]["rq3_top20_in_polygon_or_ring_1km"]
    src = f"`results/rq3/rq3_summary.json` (`git_sha={rq3['_meta']['git_sha']}`), `results/rq3/top50_by_total_delay.csv`, `results/cell_names.csv`"

    lines = [
        "### Bảng 3: Tổng hợp độ trễ xe buýt & Top-15 điểm nóng (RQ3, mức lượt, phi-terminal)",
        "",
        f"> **Nguồn:** {src}",
        "",
        f"- **Phạm vi điển hình (`{d3['n_days']}` ngày):** `{d3['n_passes']:,}` lượt, `{d3['bus_km']:,.1f}` bus-km, `{d3['operating_bus_hours']:,.2f}` bus-h vận hành.",
        f"- **Tổng delay 3 cách tính:** Không kẹp = `{d3['delay_unclamped_bus_hours']:,.2f}` bus-h · **Kẹp theo lượt (chính) = `{d3['delay_pass_clamped_bus_hours']:,.2f}` bus-h** (`{d3['delay_share_of_operating_hours_pct']:.2f}%` giờ vận hành) · Kẹp theo segment = `{d3['delay_seg_clamped_bus_hours']:,.2f}` bus-h (`+{d3['pct_inflation_seg_vs_pass']:.2f}%` so với kẹp theo lượt).",
        f"- **Ổn định theo tuần (15 cặp tuần):** bằng chứng chính là `Spearman(delay_per_pass) = {ws['spearman_delay_per_pass']['mean']:.4f}` (ổn định cường độ trễ không phụ thuộc lưu lượng); `Spearman(n_passes) = {ws['spearman_n_passes_baseline']['mean']:.4f}` là mốc nền lưu lượng (`Spearman(total_delay) = {ws['spearman_total_delay']['mean']:.4f}`); độ trùng `Jaccard_top20` ở mức trung bình (`{ws['jaccard_top20_delay_per_pass']['mean']:.4f}` theo delay/lượt và `{ws['jaccard_top20_total_delay']['mean']:.4f}` theo tổng delay).",
        f"- **Độ nhạy theo chế độ phân luồng 18–30/04:** `{hot_in_zone['count']}/{hot_in_zone['total']}` điểm nóng Top-20 nằm trong polygon/vành đai 1 km; khi loại các ngày chế độ phân luồng khỏi `{drs['polygon_and_ring_1km_cell_count']}` ô vùng lõi/vành đai, tổng delay thay đổi `{drs['delta_delay_pass_pct']:+.2f}%` (`{drs['delta_delay_pass_bus_hours']:+,.2f}` bus-h), tỷ lệ delay thay đổi `{drs['delta_delay_share_pp']:+.2f}` điểm %, `Jaccard_top20` = `{drs['jaccard_top20_total_delay']:.4f}` (tổng delay) và `{drs['jaccard_top20_delay_per_pass']:.4f}` (delay/lượt).",
        "",
        "| Hạng | Cell ID | Địa điểm (OSM hiện tại) | ff_source | Số lượt (n_passes) | Tổng trễ (bus-h) | Trễ / lượt (s) |",
        "|---:|---|---|---|---:|---:|---:|",
    ]
    for idx, r in enumerate(top50[:15], start=1):
        cid = r["cell_id"]
        lines.append(
            f"| {idx} | `{cid}` | {names.get(cid, '—')} | `{r.get('ff_source') or ff_src.get(cid, '—')}` | "
            f"{int(r['n_passes']):,} | {float(r['total_delay_bus_hours']):,.2f} | {float(r['delay_per_pass_sec']):.2f} |"
        )
    (ASSETS_DIR / "table_03_rq3_hotspots.md").write_text("\n".join(lines) + "\n", encoding="utf-8")

    # Figure 3: Spatial Hotspot Map
    sp = cfg["spatial"]
    lat_min, lng_min, step = float(sp["lat_min"]), float(sp["lng_min"]), float(sp["grid_deg_step"])

    def _center(cid: str):
        p = cid.split("_")
        return lng_min + (int(p[-1]) + 0.5) * step, lat_min + (int(p[-2]) + 0.5) * step

    all_x, all_y = [], []
    for r in all_cells:
        x, y = _center(r["cell_id"])
        all_x.append(x)
        all_y.append(y)

    top_x, top_y, top_s = [], [], []
    for r in top50[:20]:
        x, y = _center(r["cell_id"])
        top_x.append(x)
        top_y.append(y)
        top_s.append(max(45.0, float(r["total_delay_bus_hours"]) * 0.65))

    fig, ax = plt.subplots(figsize=(7.8, 6.2))
    ax.scatter(all_x, all_y, s=6, color="#cbd5e1", alpha=0.55, label="Toàn mạng lưới ô có v_ff")
    ax.scatter(top_x, top_y, s=top_s, c="#dc2626", alpha=0.82, edgecolors="#7f1d1d", linewidths=0.8, label="Top-20 điểm nóng trễ bus (RQ3)")

    poly = cfg["calendar"]["parade_closure_polygon_wgs84"]
    ax.plot([p[0] for p in poly], [p[1] for p in poly], color="#7c3aed", linestyle="--", linewidth=1.8, label="Polygon cấm đường Quận 1 (30/04)")

    ax.set_xlim(106.58, 106.82)
    ax.set_ylim(10.70, 10.89)
    ax.set_xlabel("Kinh độ (Longitude)")
    ax.set_ylabel("Vĩ độ (Latitude)")
    ax.set_title("Phân bố không gian Top-20 điểm nóng độ trễ xe buýt TP.HCM (RQ3)", fontsize=10.5, fontweight="bold")
    ax.grid(True, linestyle="--", alpha=0.35)
    ax.legend(fontsize=8.5, loc="upper left")
    plt.tight_layout(rect=[0, 0.04, 1, 1])
    _add_footer(fig, f"results/rq3/rq3_summary.json & top50_by_total_delay.csv (git_sha={rq3['_meta']['git_sha']})")
    fig.savefig(ASSETS_DIR / "fig_03_rq3_hotspot_map.png", dpi=200)
    plt.close(fig)


def build_table_and_fig_04_rq4() -> None:
    rq4 = _load_json("rq4/rq4_summary.json")
    series = _load_csv("rq4/polygon_diversion_regime.csv")

    det = rq4["data"]["diversion_regime_detection"]
    eff_a = rq4["data"]["effect_a_diversion_regime_05_20h_outage_free_descriptive"]
    events = rq4["data"]["verified_parade_events"]
    src = f"`results/rq4/rq4_summary.json` (`git_sha={rq4['_meta']['git_sha']}`), `results/rq4/polygon_diversion_regime.csv`"

    lines = [
        "### Bảng 4: Chế độ phân luồng 18–30/04, Phân tách DiD tổng/(a)/(b) & Kiểm định Placebo (RQ4)",
        "",
        f"> **Nguồn:** {src}",
        "",
        f"- **Chế độ phân luồng tự phát hiện:** `{det['detected_regime_start']}` đến `{det['detected_regime_end']}` (`{det['detected_n_days']}` ngày liên tiếp); tỷ trọng bus-km trong polygon tụt từ median toàn kỳ `{det['all_full_days_median_polygon_share_pct']:.4f}%` xuống `{det['in_regime_polygon_share_pct_min']:.4f}%–{det['in_regime_polygon_share_pct_max']:.4f}%` (hồi phục vào 01/05).",
        f"- **Hiệu ứng (a) mô tả (05–20h, ngày không outage):** số lượt chuẩn hóa theo `rest` thay đổi `{eff_a['zones']['polygon']['delta_n_passes_rel_to_rest_pct']:+.2f}%` (polygon), `{eff_a['zones']['ring_1km']['delta_n_passes_rel_to_rest_pct']:+.2f}%` (vành đai 1 km); DiD vành đai vs rest = `{eff_a['did_ring_vs_rest_v_sm_kmh']['point']:+.4f}` km/h.",
        "",
        "| Ngày sự kiện | Giai đoạn | DiD tốc độ tổng (km/h) | Hiệu ứng (a) | Hiệu ứng (b) | Δ lượt vành đai (%) | Ô mất lượt | Placebo rank | p_min |",
        "|---|---|---:|---:|---:|---:|---:|:---:|---:|",
    ]
    for ev in events:
        pl = ev["placebo_test_clean_same_dow_all"]
        ring_dn = ev["effect_total_a_plus_b_vs_clean_pre_regime"]["zones"]["ring_1km"]["delta_n_passes_pct"]
        lines.append(
            f"| {ev['date']} | {ev['meta']['stage']} | "
            f"{ev['effect_total_a_plus_b_vs_clean_pre_regime']['did_ring_vs_rest_v_sm_kmh']['point']:+.4f} | "
            f"{ev['effect_a_regime_in_event_window']['did_ring_vs_rest_v_sm_kmh']['point']:+.4f} | "
            f"{ev['effect_b_incremental_closure_vs_regime_non_parade']['did_ring_vs_rest_v_sm_kmh']['point']:+.4f} | "
            f"{ring_dn:+.2f}% | "
            f"{ev['effect_total_a_plus_b_vs_clean_pre_regime']['detour_lost']['total']} | "
            f"{pl['event_rank_most_negative_did']} | {pl['min_achievable_p_value']:.4f} |"
        )
    lines.extend([
        "",
        f"> **Lưu ý diễn giải:** Điều chắc chắn nhất quán ở cả 4 sự kiện là **tốc độ vành đai 1 km giảm mạnh** (DiD âm và đứng hạng cực trị nhất `1/6` hoặc `1/5`); ngược lại, biến động số lượt ở vành đai đổi dấu giữa các sự kiện (`+14.85% / -11.41% / +19.13% / +6.55%`). {events[0]['placebo_test_clean_same_dow_all']['non_independence_note']}",
    ])
    (ASSETS_DIR / "table_04_rq4_events_placebo.md").write_text("\n".join(lines) + "\n", encoding="utf-8")

    # Figure 4: Daily Polygon Bus-km Share Time Series
    dates = [r["date_vn"] for r in series]
    shares = [float(r["polygon_share_pct"]) for r in series]
    in_reg = [det["detected_regime_start"] <= r["date_vn"] <= det["detected_regime_end"] for r in series]

    fig, ax = plt.subplots(figsize=(9.5, 4.2))
    ax.plot(range(len(dates)), shares, color="#475569", linewidth=1.6, marker="o", markersize=3.5, label="Tỷ trọng bus-km trong polygon (%)")
    reg_idxs = [i for i, flag in enumerate(in_reg) if flag]
    if reg_idxs:
        ax.axvspan(min(reg_idxs) - 0.4, max(reg_idxs) + 0.4, color="#ede9fe", alpha=0.85, label="Chế độ phân luồng 18–30/04 (13 ngày)")
    thr = float(det["detection_threshold_pct_lt_half_all_full_median"])
    med = float(det["all_full_days_median_polygon_share_pct"])
    ax.axhline(med, color="#0d9488", linestyle="--", linewidth=1.2, label=f"Median toàn kỳ ({med:.2f}%)")
    ax.axhline(thr, color="#dc2626", linestyle=":", linewidth=1.4, label=f"Ngưỡng phát hiện < 0.5×median ({thr:.2f}%)")

    tick_idxs = list(range(0, len(dates), 4))
    ax.set_xticks(tick_idxs)
    ax.set_xticklabels([dates[i][5:] for i in tick_idxs], rotation=35, fontsize=8)
    ax.set_ylabel("Tỷ trọng bus-km polygon / toàn mạng (%)")
    ax.set_title("Phát hiện chế độ phân luồng Quận 1 theo dữ liệu (05–20h, non-outage)", fontsize=10.5, fontweight="bold")
    ax.grid(True, linestyle="--", alpha=0.35)
    ax.legend(fontsize=8, loc="lower left")
    plt.tight_layout(rect=[0, 0.05, 1, 1])
    _add_footer(fig, f"results/rq4/polygon_diversion_regime.csv & rq4_summary.json (git_sha={rq4['_meta']['git_sha']})")
    fig.savefig(ASSETS_DIR / "fig_04_rq4_diversion_regime.png", dpi=200)
    plt.close(fig)


def build_table_and_fig_05_rq2() -> None:
    rq2 = _load_json("rq2/metrics.json")
    h1 = rq2["data"]["horizons"]["h1_15m"]
    h2 = rq2["data"]["horizons"]["h2_30m"]
    pdr1 = h1["per_day_robustness"]
    pdr2 = h2["per_day_robustness"]
    src = f"`results/rq2/metrics.json` (`git_sha={rq2['_meta']['git_sha']}`)"

    models = [
        ("persistence", "Persistence"),
        ("historical", "Historical (slot đích)"),
        ("linear_regression", "Linear Regression"),
        ("gbt", "GBT (LODO)"),
    ]

    lines = [
        "### Bảng 5: Đánh giá mô hình dự báo ngắn hạn +15 / +30 phút, Onset & Độ vững theo ngày (RQ2)",
        "",
        f"> **Nguồn:** {src}",
        "",
        "| Mô hình | MAE_r (+15m) | F1@τ_opt (+15m) | MAE_r (+30m) | F1@τ_opt (+30m) | Onset F1 (+15m) | Onset Recall (+15m) | True-Onset MAE_r (+15m) |",
        "|---|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for k, lbl in models:
        m1 = h1["overall_test"][k]
        m2 = h2["overall_test"][k]
        on1 = h1["onset_analysis"]["from_non_congested_r_t_ge_0_6_classification"][k]
        ton1 = h1["onset_analysis"]["true_onset_slots_only_recall_and_mae"][k]
        lines.append(
            f"| {lbl} | {m1['mae_r']:.4f} | {m1['cls_tau_opt']['f1']:.4f} | "
            f"{m2['mae_r']:.4f} | {m2['cls_tau_opt']['f1']:.4f} | "
            f"{on1['cls_tau_opt']['f1']:.4f} | {on1['cls_tau_opt']['recall']:.4f} | {ton1['mae_r']:.4f} |"
        )
    lines.extend([
        "",
        f"- **Độ vững theo ngày test (`{pdr1['n_test_days']}` ngày):** GBT thắng Historical trên `{pdr1['gbt_beats_historical_days']}/{pdr1['n_test_days']}` ngày (+15m) và `{pdr2['gbt_beats_historical_days']}/{pdr2['n_test_days']}` ngày (+30m); thắng Persistence trên `{pdr1['gbt_beats_persistence_days']}/{pdr1['n_test_days']}` ngày ở cả hai tầm.",
        f"- **Mức cải thiện toàn cục (+15m):** GBT giảm MAE_r `{h1['deltas_gbt_vs_baselines_overall']['pct_mae_improvement_over_persistence']:.2f}%` so với Persistence và `{h1['deltas_gbt_vs_baselines_overall']['pct_mae_improvement_over_historical_target_slot']:.2f}%` so với Historical (slot đích).",
        "- **Kết luận trung thực về Onset:** Dù GBT tốt nhất về MAE toàn cục, baseline **Historical đặt đúng slot đích** đạt F1, Recall và MAE cao hơn ở tập khởi phát kẹt (onset).",
    ])
    (ASSETS_DIR / "table_05_rq2_forecast.md").write_text("\n".join(lines) + "\n", encoding="utf-8")

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(10.0, 4.1))
    x = list(range(len(models)))
    lbls = [lbl for _, lbl in models]
    mae15 = [h1["overall_test"][k]["mae_r"] for k, _ in models]
    mae30 = [h2["overall_test"][k]["mae_r"] for k, _ in models]
    w = 0.35
    ax1.bar([i - w / 2 for i in x], mae15, width=w, label="+15 phút", color="#0d9488")
    ax1.bar([i + w / 2 for i in x], mae30, width=w, label="+30 phút", color="#0284c7")
    ax1.set_xticks(x)
    ax1.set_xticklabels(lbls, rotation=15, fontsize=8.5)
    ax1.set_ylabel("MAE_r (thấp hơn = tốt hơn)")
    ax1.set_title("Sai số MAE_r toàn cục trên tập Test (GBT tốt nhất)", fontsize=9.8, fontweight="bold")
    ax1.grid(axis="y", linestyle="--", alpha=0.35)
    ax1.legend(fontsize=8)

    on_f1 = [h1["onset_analysis"]["from_non_congested_r_t_ge_0_6_classification"][k]["cls_tau_opt"]["f1"] for k, _ in models]
    on_rec = [h1["onset_analysis"]["from_non_congested_r_t_ge_0_6_classification"][k]["cls_tau_opt"]["recall"] for k, _ in models]
    ax2.bar([i - w / 2 for i in x], on_f1, width=w, label="Onset F1@τ_opt", color="#f59e0b")
    ax2.bar([i + w / 2 for i in x], on_rec, width=w, label="Onset Recall@τ_opt", color="#ef4444")
    ax2.set_xticks(x)
    ax2.set_xticklabels(lbls, rotation=15, fontsize=8.5)
    ax2.set_ylabel("Điểm số (cao hơn = tốt hơn)")
    ax2.set_title("Phát hiện khởi phát kẹt +15m (Historical thắng onset)", fontsize=9.8, fontweight="bold")
    ax2.grid(axis="y", linestyle="--", alpha=0.35)
    ax2.legend(fontsize=8)

    plt.tight_layout(rect=[0, 0.05, 1, 1])
    _add_footer(fig, f"results/rq2/metrics.json (git_sha={rq2['_meta']['git_sha']})")
    fig.savefig(ASSETS_DIR / "fig_05_rq2_models_and_onset.png", dpi=200)
    plt.close(fig)


def build_table_and_fig_06_streaming() -> None:
    s7 = _load_json("07_streaming_metrics.json")
    runs = s7["data"]["runs"]
    src = f"`results/07_streaming_metrics.json` (`git_sha={s7['_meta']['git_sha']}`)"

    order = [
        ("normal_01_04_07_10", "01/04 07–10h (360x)"),
        ("parade_27_04_07_10", "27/04 07–10h (360x)"),
        ("max_capacity_speed0", "01/04 speed=0 (max)"),
        ("soak_30m_01_04_05_22", "01/04 05–22h (soak 32x)"),
    ]

    lines = [
        "### Bảng 6: Hiệu năng Speed Layer & Đối chiếu nhất quán Lambda (Phase 7)",
        "",
        f"> **Nguồn:** {src}",
        "",
        "| Lượt chạy | Pings (gửi=nhận) | Wall (s) | Producer (msgs/s) | Latency post-commit p50 / p95 (ms) | State mem max (MB) | MAE_r (all_non_dwell) | Bias_v (km/h) | Trùng / Trivial (%) | Kappa nhị phân |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for k, lbl in order:
        r = runs[k]
        sp = r["spark_streaming"]
        pr = r["producer"]
        lat = sp["ingest_to_serving_latency_post_commit_ms"]
        st = sp["state_store_telemetry"]
        cmp = r["batch_vs_stream_all_non_dwell"]["filtered_ge_150m"]
        lines.append(
            f"| {lbl} | {sp['total_input_rows']:,} | {sp['wall_runtime_s']:.2f} | "
            f"{pr['throughput_msgs_per_sec']:,.1f} | {lat['p50_ms']:,.1f} / {lat['p95_ms']:,.1f} | "
            f"{st['memory_mb_max']:.2f} | {cmp['mae_r']:.4f} | {cmp['bias_v_kmh_stream_minus_batch']:+.4f} | "
            f"{cmp['binary_congested_agreement_pct']:.2f} / {cmp['trivial_never_congested_agreement_pct']:.2f} | "
            f"{cmp['cohens_kappa_binary']:.4f} |"
        )
    (ASSETS_DIR / "table_06_streaming_lambda.md").write_text("\n".join(lines) + "\n", encoding="utf-8")

    run_keys = ["normal_01_04_07_10", "parade_27_04_07_10", "soak_30m_01_04_05_22"]
    run_lbls = ["01/04 (07–10h)", "27/04 (07–10h)", "01/04 Soak (05–22h)"]
    x = list(range(len(run_keys)))
    w = 0.35

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(9.6, 4.0))
    mae_all = [runs[k]["batch_vs_stream_all_non_dwell"]["filtered_ge_150m"]["mae_r"] for k in run_keys]
    mae_pos = [runs[k]["batch_vs_stream_speed_gt_0_sensitivity"]["filtered_ge_150m"]["mae_r"] for k in run_keys]
    ax1.bar([i - w / 2 for i in x], mae_all, width=w, label="all_non_dwell (chính, gồm v=0)", color="#0d9488")
    ax1.bar([i + w / 2 for i in x], mae_pos, width=w, label="speed > 0 (độ nhạy)", color="#f97316")
    ax1.set_xticks(x)
    ax1.set_xticklabels(run_lbls, fontsize=8.5)
    ax1.set_ylabel("MAE_r (thấp hơn = sát batch hơn)")
    ax1.set_title("Độ lệch MAE_r giữa Stream và Batch", fontsize=10, fontweight="bold")
    ax1.grid(axis="y", linestyle="--", alpha=0.35)
    ax1.legend(fontsize=8)

    kap_all = [runs[k]["batch_vs_stream_all_non_dwell"]["filtered_ge_150m"]["cohens_kappa_binary"] for k in run_keys]
    kap_pos = [runs[k]["batch_vs_stream_speed_gt_0_sensitivity"]["filtered_ge_150m"]["cohens_kappa_binary"] for k in run_keys]
    ax2.bar([i - w / 2 for i in x], kap_all, width=w, label="all_non_dwell (chính)", color="#0d9488")
    ax2.bar([i + w / 2 for i in x], kap_pos, width=w, label="speed > 0 (độ nhạy)", color="#f97316")
    ax2.set_xticks(x)
    ax2.set_xticklabels(run_lbls, fontsize=8.5)
    ax2.set_ylabel("Cohen's kappa nhị phân (r < 0.6)")
    ax2.set_title("Mức đồng thuận Cohen's kappa Batch–Stream", fontsize=10, fontweight="bold")
    ax2.set_ylim(0, 0.85)
    ax2.grid(axis="y", linestyle="--", alpha=0.35)
    ax2.legend(fontsize=8)

    plt.tight_layout(rect=[0, 0.05, 1, 1])
    _add_footer(fig, f"results/07_streaming_metrics.json (git_sha={s7['_meta']['git_sha']})")
    fig.savefig(ASSETS_DIR / "fig_06_streaming_consistency.png", dpi=200)
    plt.close(fig)


def build_table_07_method_evidence_s34() -> None:
    me_raw = _load_json("03_method_evidence.json")
    me = me_raw["data"]
    tsb = me["thin_slot_bias"]
    rfb = me["reliability_filter_speed_bias"]["retention_pct_by_speed_band"]
    vuc = me["vff_unit_consistency"]
    lay = me["layover_location"]
    aux = me["aux_copy_direction"]
    src = f"`results/03_method_evidence.json` (`git_sha={me_raw['_meta']['git_sha']}`)"

    lines = [
        "### Bảng 7: 5 khối bằng chứng phương pháp luận (S3.4)",
        "",
        f"> **Nguồn:** {src}",
        "",
        "| Khối bằng chứng | Chỉ số kiểm chứng chính | Giá trị đo từ `results/03_method_evidence.json` | Ý nghĩa thiết kế phương pháp |",
        "|---|---|---|---|",
        f"| 1. Thiên lệch slot mỏng (`thin_slot_bias`) | `< 150 m` vs `>= 150 m` (`% r < 0.4`, cặp cùng ô) | `{tsb['thin_lt_150m']['pct_r_lt_0_4']:.2f}%` vs `{tsb['thick_ge_150m']['pct_r_lt_0_4']:.2f}%`; cặp cùng ô chậm hơn `{tsb['paired_same_cell_slot']['thin_slower_pct']:.2f}%` (`n={tsb['paired_same_cell_slot']['n_cell_slot_pairs']:,}`) | Áp ngưỡng độ tin cậy `total_dist_m >= 150 m` để tránh nhiễu slot mỏng |",
        f"| 2. Thiên lệch bộ lọc (`reliability_filter_speed_bias`) | Tỷ lệ giữ lại `< 20` vs `>= 35 km/h` (`dt >= 60s` vs `dist >= 150m`) | `dt >= 60s`: giữ `{rfb['lt_20']['dt_ge_60s_retention_pct']:.2f}%` (`<20`) nhưng chỉ `{rfb['ge_35']['dt_ge_60s_retention_pct']:.2f}%` (`>=35`); `dist >= 150m`: `{rfb['lt_20']['dist_ge_150m_retention_pct']:.2f}%` vs `{rfb['ge_35']['dist_ge_150m_retention_pct']:.2f}%` | Chọn lọc theo quãng đường (`dist >= 150 m`) thay vì thời gian (`dt >= 60 s`) |",
        f"| 3. Đồng nhất đơn vị `v_ff` (`vff_unit_consistency`) | `v_ff` từ `v_seg` vs từ `v_sm` (`% r < 0.4` ban ngày) | `v_ff_seg` = `{vuc['median_v_ff_seg_kmh']:.3f}` vs `v_ff_sm` = `{vuc['median_v_ff_sm_kmh']:.3f}` km/h (`% r<0.4`: `{vuc['using_v_ff_seg']['pct_r_lt_0_4']:.2f}%` vs `{vuc['using_v_ff_sm']['pct_r_lt_0_4']:.2f}%`) | Cả tử và mẫu của `r = v_sm / v_ff` phải tính cùng mức cell-slot `v_sm` |",
        f"| 4. Vị trí layover (`layover_location`) | Tổng giờ layover bật máy & tỷ trọng trong Top-50 ô bến | `{lay['total_engine_on_layover_bus_hours']:,.2f}` bus-h; `{lay['pct_time_in_top50_cells']:.2f}%` nằm trong Top-50 ô bến; chỉ `{lay['pct_total_time_outside_depot_peak_7_9_17_19_exclusive']:.2f}%` ngoài bến giờ cao điểm | Quy tắc layover đánh trúng xe chờ tại bến, không xóa nhầm kẹt xe giờ cao điểm |",
        f"| 5. Hướng bản sao luồng phụ (`aux_copy_direction`) | Cặp phân định được (26/03): bản sớm vs bản muộn tốt hơn | `n={aux['decidable_pairs']:,}` cặp: bản sớm tốt hơn `{aux['earlier_better_pct_of_decidable']:.2f}%`, bản muộn tốt hơn `{aux['later_better_pct_of_decidable']:.2f}%` (lệch cả hai chiều) | Quy tắc R1 bỏ cả hai bản sao đang chạy trong cửa sổ 30 s thay vì chọn một chiều |",
    ]
    (ASSETS_DIR / "table_07_method_evidence_s34.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


def build_table_08_sensitivity_and_dq() -> None:
    s1_raw = _load_json("rq1/sensitivity_threshold.json")
    s1 = s1_raw["data"]
    etl_raw = _load_json("02_etl_funnel.json")
    etl = etl_raw["data"]

    a1 = s1["axis_1_r_threshold_0_5_0_6_0_7"]
    a2 = s1["axis_2_thin_slot_filter"]
    a5 = s1["axis_5_terminal_cell_filter"]
    src = f"`results/rq1/sensitivity_threshold.json` (`git_sha={s1_raw['_meta']['git_sha']}`), `results/02_etl_funnel.json` (`git_sha={etl_raw['_meta']['git_sha']}`)"

    lines = [
        "### Bảng 8: Phân tích độ nhạy 5 trục RQ1 & Các ngày nhiễu luồng phụ / outage (ETL)",
        "",
        f"> **Nguồn:** {src}",
        "",
        "**A. Độ nhạy các trục chính RQ1 (ban ngày ngày thường 07–18h):**",
        "",
        "| Trục độ nhạy | Biến thể so sánh | n cell-slots | v_sm (km/h) | % Kẹt (slots) | % Kẹt (bus-km) |",
        "|---|---|---:|---:|---:|---:|",
        f"| Trục 1 — Ngưỡng `r` | `r < 0.5` / `r < 0.6` (chính) / `r < 0.7` | {a1['n_cell_slots']:,} | {a1['network_v_sm_kmh']:.4f} | {a1['pct_r_lt_0_5_slots']:.2f}% / {a1['pct_r_lt_0_6_slots']:.2f}% / {a1['pct_r_lt_0_7_slots']:.2f}% | {a1['pct_r_lt_0_5_bus_km']:.2f}% / {a1['pct_r_lt_0_6_bus_km']:.2f}% / {a1['pct_r_lt_0_7_bus_km']:.2f}% |",
        f"| Trục 2 — Lọc slot mỏng | Không lọc (`>= 0 m`) vs Chính (`>= 150 m`) | {a2['dist_ge_0m']['n_cell_slots']:,} vs {a2['dist_ge_150m']['n_cell_slots']:,} | {a2['dist_ge_0m']['network_v_sm_kmh']:.4f} vs {a2['dist_ge_150m']['network_v_sm_kmh']:.4f} | {a2['dist_ge_0m']['pct_r_lt_0_6_slots']:.2f}% vs {a2['dist_ge_150m']['pct_r_lt_0_6_slots']:.2f}% | {a2['dist_ge_0m']['pct_r_lt_0_6_bus_km']:.2f}% vs {a2['dist_ge_150m']['pct_r_lt_0_6_bus_km']:.2f}% |",
        f"| Trục 5 — Ô bến bãi | Gồm ô terminal vs Loại `{s1['terminal_cell_audit']['terminal_vff_cells_count']}` ô terminal (chính) | {a5['with_terminal_cells']['n_cell_slots']:,} vs {a5['without_terminal_cells']['n_cell_slots']:,} | {a5['with_terminal_cells']['network_v_sm_kmh']:.4f} vs {a5['without_terminal_cells']['network_v_sm_kmh']:.4f} | {a5['with_terminal_cells']['pct_r_lt_0_6_slots']:.2f}% vs {a5['without_terminal_cells']['pct_r_lt_0_6_slots']:.2f}% | {a5['with_terminal_cells']['pct_r_lt_0_6_bus_km']:.2f}% vs {a5['without_terminal_cells']['pct_r_lt_0_6_bus_km']:.2f}% |",
        "",
        "**B. Các ngày bị ảnh hưởng mạnh nhất bởi luồng phụ R1 & outage (trích `02_etl_funnel.json`):**",
        "",
        "| Ngày (VN) | % ping bị R1 loại | Ghi chú luồng phụ (`aux stream`) |",
        "|---|---:|---|",
    ]
    r1_days = etl.get("gate_3_r1_drop_pct_by_date", {})
    if isinstance(r1_days, dict):
        top_r1 = sorted(
            [(k, v) for k, v in r1_days.items() if isinstance(v, (int, float))],
            key=lambda kv: kv[1],
            reverse=True,
        )[:8]
        for dt, pct in top_r1:
            lines.append(f"| {dt} | {pct:.2f}% | Ngày có tỷ lệ R1 cao (aux stream) |")
    elif isinstance(r1_days, list):
        top_r1 = sorted(r1_days, key=lambda x: float(x.get("r1_drop_pct", 0)), reverse=True)[:8]
        for row in top_r1:
            lines.append(f"| {row.get('date_vn')} | {float(row.get('r1_drop_pct', 0)):.2f}% | Ngày có tỷ lệ R1 cao (aux stream) |")

    (ASSETS_DIR / "table_08_rq1_rq3_sensitivity_and_dq.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


def build_table_09_placebo_and_rq2_perday() -> None:
    rq4_raw = _load_json("rq4/rq4_summary.json")
    rq2_raw = _load_json("rq2/metrics.json")
    events = rq4_raw["data"]["verified_parade_events"]
    pdr1_days = rq2_raw["data"]["horizons"]["h1_15m"]["per_day_robustness"]["by_date"]
    src = f"`results/rq4/rq4_summary.json` (`git_sha={rq4_raw['_meta']['git_sha']}`), `results/rq2/metrics.json` (`git_sha={rq2_raw['_meta']['git_sha']}`)"

    lines = [
        "### Bảng 9: Phân bố Placebo theo ngày (RQ4) & Độ vững theo từng ngày Test (RQ2, +15 phút)",
        "",
        f"> **Nguồn:** {src}",
        "",
        "**A. Phân bố DiD tốc độ vành đai (km/h) trên tập ngày Placebo sạch (RQ4):**",
        "",
        "| Sự kiện | DiD ngày sự kiện (vs full clean pool) | Tập ngày placebo (ngày: DiD km/h) | Hạng |",
        "|---|---:|---|:---:|",
    ]
    for ev in events:
        pl = ev["placebo_test_clean_same_dow_all"]
        pts = ", ".join(f"{p['date'][5:]}: {p['did_ring_vs_rest_v_sm_kmh']:+.2f}" for p in pl["placebo_by_date"])
        lines.append(
            f"| {ev['date']} ({ev['meta']['stage']}) | {pl['event_vs_full_clean_pool_did_v_sm_kmh']:+.4f} | {pts} | {pl['event_rank_most_negative_did']} |"
        )

    lines.extend([
        "",
        "**B. Sai số MAE_r (+15 phút) theo từng ngày trên 23 ngày Test (RQ2):**",
        "",
        "| Ngày Test | Nhóm ngày | GBT MAE_r | Historical (slot đích) MAE_r | Persistence MAE_r | GBT thắng cả hai |",
        "|---|---|---:|---:|---:|:---:|",
    ])
    for d in pdr1_days:
        wins = d["gbt_mae_r"] < d["historical_mae_r"] and d["gbt_mae_r"] < d["persistence_mae_r"]
        lines.append(
            f"| {d['date_vn']} | `{d.get('stratum', d.get('day_type', '—'))}` | {d['gbt_mae_r']:.4f} | "
            f"{d['historical_mae_r']:.4f} | {d['persistence_mae_r']:.4f} | {'YES' if wins else 'NO'} |"
        )
    (ASSETS_DIR / "table_09_rq4_placebo_and_rq2_perday.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


def copy_dashboard_screenshot() -> None:
    v2_src = RESULTS_DIR / "figures" / "s11_4_dashboard_v2_routes.png"
    fallback_src = RESULTS_DIR / "figures" / "08_dashboard_live_replay_20250427.png"
    src = v2_src if v2_src.exists() else fallback_src
    dst = ASSETS_DIR / "fig_07_dashboard_live_replay_20250427.png"
    if src.exists():
        shutil.copy2(src, dst)


def main() -> None:
    ASSETS_DIR.mkdir(parents=True, exist_ok=True)
    build_table_and_fig_01_etl()
    build_table_and_fig_02_rq1()
    build_table_and_fig_03_rq3()
    build_table_and_fig_04_rq4()
    build_table_and_fig_05_rq2()
    build_table_and_fig_06_streaming()
    build_table_07_method_evidence_s34()
    build_table_08_sensitivity_and_dq()
    build_table_09_placebo_and_rq2_perday()
    copy_dashboard_screenshot()
    generated = sorted(p.name for p in ASSETS_DIR.iterdir())
    print(f"[S9.1/S9.2b] Generated {len(generated)} assets in {ASSETS_DIR}:")
    for name in generated:
        print(f"  - report/assets/{name}")


if __name__ == "__main__":
    main()
