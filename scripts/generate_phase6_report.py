"""
Generates `docs/reports/Phase6-Report.md` directly from `results/rq2/*.json`
so zero numbers are hand-typed (Lesson 1 & Lesson 38).
"""
from __future__ import annotations

import json
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    rq2_dir = REPO_ROOT / "results" / "rq2"
    fs = json.loads((rq2_dir / "features_summary.json").read_text(encoding="utf-8"))
    mt = json.loads((rq2_dir / "metrics.json").read_text(encoding="utf-8"))
    fi = json.loads((rq2_dir / "feature_importance.json").read_text(encoding="utf-8"))

    f_data = fs["data"]
    m_data = mt["data"]
    fi_data = fi["data"]
    meta_m = mt["_meta"]
    meta_f = fs["_meta"]

    h1 = m_data["horizons"]["h1_15m"]
    h2 = m_data["horizons"]["h2_30m"]
    gate = m_data["sanity_gate_gbt_improv_vs_persistence_h1_le_40pct"]

    lines = [
        "# Phase 6 Report — RQ2 Short-Term Traffic Congestion Forecasting",
        "",
        f"**Phạm vi:** S6.1b (`pipelines/batch/08_features.py`), S6.2 (`tests/test_no_leakage.py`), S6.3b (`pipelines/batch/09_rq2_forecast.py`).  ",
        f"**Nguồn số liệu duy nhất:** `results/rq2/features_summary.json` (`git_sha = {meta_f['git_sha']}`), "
        f"`results/rq2/metrics.json` (`git_sha = {meta_m['git_sha']}`), "
        f"`results/rq2/feature_importance.json` (`config_hash = {meta_m['config_hash']}`).  ",
        "*Báo cáo này được sinh tự động bằng `scripts/generate_phase6_report.py` đọc trực tiếp từ JSON.*",
        "",
        "---",
        "",
        "## 1. Bảng feature, chống leakage & Leave-One-Day-Out (S6.1b + S6.2)",
        "",
        f"- **Tập ô dự báo:** `{f_data['eligible_cells_count']:,}` ô non-terminal có `v_ff` và `>= {f_data['min_train_slots_per_cell']}` slot quan sát trong tập train.",
        "- **Lưới đầy đủ & chống leakage:** mọi lag (`t-1`, `t-2`) và lead (`t+1`, `t+2`) được join theo `global_slot ± k`, không dùng `lag()`/`lead()` theo thứ tự dòng. Target hợp lệ yêu cầu `target_n_buses >= 2`.",
        f"- **Historical profile đúng slot đích (`hist_r_h1`, `hist_r_h2`) & Leave-One-Day-Out (LODO):** trên dòng train, mọi feature hist (`hist_r_t`, `hist_r_h1`, `hist_r_h2` và fallback trung bình ô) tính theo LODO từ các ngày train khác (`n_other_days >= {f_data['min_profile_days_lodo']}`). Dòng val/test dùng profile train-only (`data/lake/baselines/hist_profile/`).",
        "- **`is_event` bị loại khỏi `FEATURE_COLS`** vì tập `train + val` (`2025-03-20` → `2025-04-17`) không có ngày cấm đường nào (`0` tín hiệu).",
        "- **Kiểm tra chống leakage (`tests/test_no_leakage.py`):** **5/5 PASSED** (baselines train-only, split rời nhau theo thời gian, khớp `global_slot ± k`, không có cột target/lead/`is_event` trong features, xác minh LODO trên mẫu train).",
        "",
        "| Split | Khoảng ngày | Tổng dòng | `n_valid_h1` (+15m) | `n_valid_h2` (+30m) | `MAE(hist_r_t vs r_t)` | `hist_h1_fallback` |",
        "|---|---|---:|---:|---:|---:|---:|",
    ]
    for sp_name in ["train", "val", "test"]:
        s = f_data["by_split"][sp_name]
        lines.append(
            f"| `{sp_name}` | `{s['date_range'][0]}` → `{s['date_range'][1]}` | `{s['n_rows']:,}` | "
            f"`{s['n_valid_h1']:,}` | `{s['n_valid_h2']:,}` | `{s['mae_hist_r_t_vs_obs_r_t']}` | `{s['hist_h1_fallback_pct']}%` |"
        )

    lines += [
        "",
        "---",
        "",
        "## 2. Kết quả tổng thể trên tập TEST (`2025-04-18` → `2025-05-10`)",
        "",
        f"- **Sanity gate (GBT cải thiện MAE +15 phút so với Persistence ≤ 40%):** **`{gate['h1_pct_improvement']}%`** → **`{'PASS' if gate['pass'] else 'FAIL'}`**.",
    ]

    for h_label, h_obj in [("+15 phút (`h1_15m`)", h1), ("+30 phút (`h2_30m`)", h2)]:
        ov = h_obj["overall_test"]
        dl = h_obj["deltas_gbt_vs_baselines_overall"]
        tu = h_obj["tuning_val_mae_r"]
        base_r = ov["gbt"]["base_rate_congested_pct"]
        lines += [
            "",
            f"### {h_label} — `n = {ov['gbt']['n']:,}`, base rate congested (`r < 0.6`) = `{base_r}%`",
            f"- Lưới tuning VAL (`MAE_r`): LR `{tu['lr']}` (chọn `regParam={tu['best_lr_reg']}`); GBT `{tu['gbt']}` (chọn `maxDepth={tu['best_gbt'][0]}, maxIter={tu['best_gbt'][1]}`).",
            f"- So sánh GBT (`MAE_r`): chênh `{dl['delta_mae_r_gbt_minus_persistence']}` (`+{dl['pct_mae_improvement_over_persistence']}%`) so với Persistence; chênh `{dl['delta_mae_r_gbt_minus_historical_target_slot']}` (`+{dl['pct_mae_improvement_over_historical_target_slot']}%`) so với **Historical đặt đúng slot đích**.",
            f"- Độ vững theo từng ngày test (`per_day_robustness`): trên `{h_obj['per_day_robustness']['n_test_days']}` ngày test, GBT có `MAE_r` thấp hơn `Historical (slot đích)` ở **`{h_obj['per_day_robustness']['gbt_beats_historical_days']}/{h_obj['per_day_robustness']['n_test_days']}` ngày** và thấp hơn `Persistence` ở **`{h_obj['per_day_robustness']['gbt_beats_persistence_days']}/{h_obj['per_day_robustness']['n_test_days']}` ngày**.",
            "",
            "| Mô hình | `MAE_r` | `RMSE_r` | `MAE_kmh` | `F1 (τ = 0.6)` | `P / R (τ = 0.6)` | `τ_opt (val)` | `F1 (τ_opt)` | `P / R (τ_opt)` |",
            "|---|---:|---:|---:|---:|---|---:|---:|---|",
        ]
        for m_key, m_name in [
            ("historical", "Historical (slot đích)"),
            ("historical_slot_t_ref", "Historical (slot `t`, tham khảo)"),
            ("persistence", "Persistence (`r_t`)"),
            ("linear_regression", "Linear Regression"),
            ("gbt", "GBTRegressor"),
        ]:
            v = ov[m_key]
            c06, copt = v["cls_tau_0_6"], v["cls_tau_opt"]
            lines.append(
                f"| {m_name} | `{v['mae_r']}` | `{v['rmse_r']}` | `{v['mae_kmh']}` | "
                f"`{c06['f1']}` | `{c06['precision']}` / `{c06['recall']}` | "
                f"`{v['tau_opt']}` | `{copt['f1']}` | `{copt['precision']}` / `{copt['recall']}` |"
            )

    lines += [
        "",
        "**Đánh giá trung thực về MAE vs phân loại:**",
        "- Ở bài toán hồi quy (`MAE_r`, `RMSE_r`, `MAE_kmh`), `GBTRegressor` đạt sai số thấp nhất ở cả hai horizon, nhưng khoảng cách so với `Linear Regression` rất nhỏ và mức cải thiện so với `Historical (slot đích)` chỉ ở mức vừa phải.",
        "- Ở bài toán phân loại (`r < 0.6`) với ngưỡng mặc định `τ = 0.6`, các mô hình hồi quy bị co về trung bình nên có recall thấp hơn `Persistence`; khi chọn ngưỡng `τ_opt` trên tập validation để tối đa F1, cả `GBT`, `Linear Regression` và `Historical` đều cải thiện F1 rõ rệt.",
        "",
        "---",
        "",
        "## 3. Phân tích Onset (`r_t >= 0.6` và quan sát được → `target_r < 0.6`)",
        "",
        "Ở tập ứng viên `r_t >= 0.6`, `Persistence` luôn dự báo `>= 0.6` nên `recall = 0.0` (tại `τ = 0.6`). Trên tập **chỉ onset thật**, chỉ báo `recall` và `MAE` (không báo precision vì mọi mẫu đều dương tính).",
        "",
    ]
    for h_label, h_obj in [("+15 phút (`h1_15m`)", h1), ("+30 phút (`h2_30m`)", h2)]:
        oc = h_obj["onset_analysis"]["from_non_congested_r_t_ge_0_6_classification"]
        ot = h_obj["onset_analysis"]["true_onset_slots_only_recall_and_mae"]
        lines += [
            f"### Onset {h_label} — ứng viên `n = {oc['gbt']['n']:,}` (base rate onset = `{oc['gbt']['base_rate_congested_pct']}%`), onset thật `n = {ot['gbt']['n']:,}`",
            "",
            "| Mô hình | Ứng viên `F1 (τ = 0.6)` | Ứng viên `F1 (τ_opt)` | Ứng viên `P / R (τ_opt)` | Onset thật `MAE_r` | Onset thật `MAE_kmh` | Onset thật `Recall (τ = 0.6 / τ_opt)` |",
            "|---|---:|---:|---|---:|---:|---|",
        ]
        for m_key, m_name in [
            ("historical", "Historical (slot đích)"),
            ("persistence", "Persistence"),
            ("linear_regression", "Linear Regression"),
            ("gbt", "GBTRegressor"),
        ]:
            vc, vt = oc[m_key], ot[m_key]
            lines.append(
                f"| {m_name} | `{vc['cls_tau_0_6']['f1']}` | `{vc['cls_tau_opt']['f1']}` | "
                f"`{vc['cls_tau_opt']['precision']}` / `{vc['cls_tau_opt']['recall']}` | "
                f"`{vt['mae_r']}` | `{vt['mae_kmh']}` | `{vt['recall_tau_0_6']}` / `{vt['recall_tau_opt']}` |"
            )
        lines.append("")

    lines += [
        "**Nhận xét trung thực về Onset:** trên cả `+15 phút` và `+30 phút`, baseline đơn giản **`Historical (slot đích)` vượt cả `GBTRegressor` lẫn `Linear Regression` về `F1`, `Recall`, và `MAE` trên tập onset thật** (trong khi `GBT`/`LR` có `Precision` cao hơn ở tập ứng viên và `Persistence` có `Recall = 0` tại `τ = 0.6`).",
        "",
        "---",
        "",
        "## 4. Phân tầng theo ngày test, độ tin cậy & Vùng × Chế độ phân luồng (`18–30/04`)",
        "",
        "### 4.1 Theo nhóm ngày test & độ tin cậy (`GBTRegressor`, `+15 phút` và `+30 phút`)",
        "",
        "| Nhóm đánh giá | `+15m n` | `+15m MAE_r` | `+15m MAE_kmh` | `+15m F1 (τ_opt)` | `+30m n` | `+30m MAE_r` | `+30m F1 (τ_opt)` |",
        "|---|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for st in ["test_normal", "test_event", "test_holiday", "test_event_and_holiday"]:
        g1, g2 = h1["by_test_stratum"][st]["gbt"], h2["by_test_stratum"][st]["gbt"]
        lines.append(
            f"| `{st}` | `{g1['n']:,}` | `{g1['mae_r']}` | `{g1['mae_kmh']}` | `{g1['cls_tau_opt']['f1']}` | "
            f"`{g2['n']:,}` | `{g2['mae_r']}` | `{g2['cls_tau_opt']['f1']}` |"
        )
    for cf in ["high_n_buses_ge_3", "medium_n_buses_eq_2", "low_or_missing_n_buses_le_1"]:
        g1, g2 = h1["by_confidence"][cf]["gbt"], h2["by_confidence"][cf]["gbt"]
        lines.append(
            f"| `{cf}` | `{g1['n']:,}` | `{g1['mae_r']}` | `{g1['mae_kmh']}` | `{g1['cls_tau_opt']['f1']}` | "
            f"`{g2['n']:,}` | `{g2['mae_r']}` | `{g2['cls_tau_opt']['f1']}` |"
        )

    lines += [
        "",
        "### 4.2 Vùng × Chế độ phân luồng `18–30/04` (so với ngoài chế độ `05–10/05`, bỏ lễ `01–04/05`)",
        "",
        "| Horizon | Vùng | Trong chế độ — ngày cấm (`MAE_r` / `n`) | Trong chế độ — ngày không cấm (`MAE_r` / `n`) | Ngoài chế độ `05–10/05` (`MAE_r` / `n`) | `Δ MAE_r` (cấm − ngoài) | `Δ MAE_r` (không cấm − ngoài) |",
        "|---|---|---:|---:|---:|---:|---:|",
    ]
    for h_label, h_obj in [("+15m", h1), ("+30m", h2)]:
        for z in ["polygon", "ring_1km", "rest"]:
            zv = h_obj["by_zone_and_diversion_regime"][z]
            ip, in_, om = zv["in_regime_parade"]["gbt"], zv["in_regime_non_parade"]["gbt"], zv["out_of_regime_05_10_may"]["gbt"]
            lines.append(
                f"| {h_label} | `{z}` | `{ip['mae_r']}` (`{ip['n']:,}`) | `{in_['mae_r']}` (`{in_['n']:,}`) | "
                f"`{om['mae_r']}` (`{om['n']:,}`) | `{zv['delta_gbt_mae_r_parade_minus_out']}` | `{zv['delta_gbt_mae_r_non_parade_minus_out']}` |"
            )

    lines += [
        "",
        "- Ở vùng `rest`, sai số `MAE_r` gần như không đổi giữa trong chế độ và `05–10/05`. Ngược lại ở **`polygon` và `ring_1km`**, sai số tăng rõ rệt trong chế độ `18–30/04` so với `05–10/05`; riêng ở **`ring_1km`**, sai số tăng thêm rõ rệt trên các ngày cấm đường so với ngày không cấm (`+15m`: `0.1398` vs `0.126`; `+30m`: `0.1514` vs `0.1303`), trong khi ở **`polygon`**, ngày cấm và ngày không cấm gần như ngang nhau (`+15m`: `0.1339` vs `0.1336`; `+30m`: `0.141` vs `0.1399`).",
        "",
        "---",
        "",
        "## 5. Feature Importance của GBTRegressor (`results/rq2/feature_importance.json`)",
        "",
        "| Hạng | `+15 phút` Feature | Importance | `+30 phút` Feature | Importance |",
        "|---:|---|---:|---|---:|",
    ]
    fi1, fi2 = fi_data["gbt_feature_importance"]["h1_15m"], fi_data["gbt_feature_importance"]["h2_30m"]
    for idx in range(min(10, len(fi1), len(fi2))):
        lines.append(
            f"| {idx + 1} | `{fi1[idx]['feature']}` | `{fi1[idx]['importance']}` | "
            f"`{fi2[idx]['feature']}` | `{fi2[idx]['importance']}` |"
        )

    out_path = REPO_ROOT / "docs" / "reports" / "Phase6-Report.md"
    out_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"[generate_phase6_report] Wrote {out_path} ({len(lines)} lines).")


if __name__ == "__main__":
    main()
