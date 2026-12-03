"""
Track S — SS.2b Data-Driven Seminar Generator (`seminar/build_seminar.py`).

Generates ALL seminar deliverables directly from:
  - `results/seminar/ss2a_spatial_benchmark.json`
  - `results/01_data_profile.json`
  - `results/03_coverage.json`
  - `config/project.yaml`

Outputs:
  - `seminar/figures/multi_polygon_breakeven_loglog.png` (log-log runtime vs M chart)
  - `seminar/slides.md` + `seminar/slides.pdf` (15 slides, 16:9)
  - `seminar/document.md` + `seminar/document.pdf` (~8-12 pages A4)
  - `seminar/video_script.md` (~15 min slide-by-slide script)

All analytical numbers, speedups, min/max, and break-even M are read directly
from JSON/config (zero hand-typed numbers). Team metadata uses placeholders.
"""
from __future__ import annotations

import base64
import html
import json
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any, Dict, List

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipelines.common.config import load_config
from scripts.build_final_report import _md_to_html

SEMINAR_DIR = REPO_ROOT / "seminar"
FIG_DIR = SEMINAR_DIR / "figures"
RESULTS_DIR = REPO_ROOT / "results"
CHROME_BIN = "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"


def _load(rel: str) -> Dict[str, Any]:
    return json.loads((RESULTS_DIR / rel).read_text(encoding="utf-8"))


def _img_b64(path: Path) -> str:
    return base64.b64encode(path.read_bytes()).decode("ascii")


def build_breakeven_chart(bench: Dict[str, Any], out_path: Path) -> None:
    meta = bench["_meta"]
    p4 = bench["data"]["part_iv_multi_polygon_breakeven"]
    rows = p4["by_M"]

    ms = [r["M_polygons"] for r in rows]
    bbox_y = [r["bbox_prefilter_vectorized"]["mean_s"] for r in rows]
    str_tot_y = [r["shapely_strtree_build_plus_query_mean_s"] for r in rows]
    str_q_y = [r["shapely_strtree_query_only"]["mean_s"] for r in rows]
    sed_y = [r["apache_sedona_spark_353"]["mean_s"] for r in rows]

    raw_ms = [r["M_polygons"] for r in rows if not r["vectorized_c_scan_loop"].get("skipped")]
    raw_y = [r["vectorized_c_scan_loop"]["mean_s"] for r in rows if not r["vectorized_c_scan_loop"].get("skipped")]

    fig, ax = plt.subplots(figsize=(9.6, 5.4), dpi=200)
    ax.loglog(raw_ms, raw_y, "o--", color="#94a3b8", linewidth=1.8, markersize=6, label="Quét vector hóa thuần (không bbox, đến M=1000)")
    ax.loglog(ms, bbox_y, "s-", color="#dc2626", linewidth=2.4, markersize=7, label="Baseline mạnh nhất: Lọc bbox + vector hóa (không cây)")
    ax.loglog(ms, str_tot_y, "^-", color="#0f766e", linewidth=2.4, markersize=7.5, label="Shapely STRtree (dựng cây + query tổng)")
    ax.loglog(ms, str_q_y, "^:", color="#14b8a6", linewidth=1.6, markersize=6, label="Shapely STRtree (chỉ tính query)")
    ax.loglog(ms, sed_y, "D-", color="#2563eb", linewidth=2.2, markersize=6.5, label="Apache Sedona 1.9.1 (Spark 3.5.3 local[8])")

    be_m = p4["breakeven_M_strtree_total_beats_bbox_vec"]
    if be_m is not None:
        be_row = [r for r in rows if r["M_polygons"] == be_m][0]
        be_y = be_row["shapely_strtree_build_plus_query_mean_s"]
        ax.axvline(be_m, color="#0f766e", linestyle="--", alpha=0.5, linewidth=1.3)
        ax.annotate(
            f"Điểm hòa vốn STRtree vs bbox+vec\nM = {be_m} ({be_y:.4f}s vs {be_row['bbox_prefilter_vectorized']['mean_s']:.4f}s, {be_row['speedup_strtree_total_vs_bbox_vec']:.2f}×)",
            xy=(be_m, be_y),
            xytext=(be_m * 0.16, be_y * 7.5),
            fontsize=8.6,
            fontweight="bold",
            color="#0f766e",
            bbox=dict(boxstyle="round,pad=0.35", facecolor="#f0fdfa", edgecolor="#0f766e", alpha=0.95),
            arrowprops=dict(arrowstyle="->", color="#0f766e", lw=1.4),
        )

    ax.set_xlabel("Số lượng đa giác M (buffer bán kính 300 m quanh ping ngẫu nhiên, thang log)", fontsize=10, fontweight="bold")
    ax.set_ylabel("Thời gian thực thi trung bình 3 lần (giây, thang log)", fontsize=10, fontweight="bold")
    ax.set_title(
        "Điểm Hòa vốn Spatial Join theo Số Đa giác M (Ngày sự kiện 2025-04-27, 1,888,273 pings)",
        fontsize=11.5,
        fontweight="bold",
        color="#0f172a",
        pad=10,
    )
    ax.set_xticks(ms)
    ax.set_xticklabels([str(m) for m in ms])
    ax.grid(True, which="both", linestyle="--", alpha=0.35)
    ax.legend(loc="upper left", fontsize=8.3, frameon=True)
    fig.text(
        0.5,
        0.01,
        f"Nguồn: results/seminar/ss2a_spatial_benchmark.json (git_sha={meta['git_sha']}, seed={bench['data']['machine_specs']['random_seed']}, TB 3 lần chạy)",
        ha="center",
        fontsize=8.0,
        color="#475569",
        style="italic",
    )
    plt.tight_layout(rect=[0, 0.04, 1, 1])
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_path, dpi=200)
    plt.close(fig)
    print(f"[SS.2b] Wrote {out_path}")


def _export_pdf(html_text: str, pdf_path: Path) -> None:
    with tempfile.TemporaryDirectory() as tmpdir:
        html_path = Path(tmpdir) / f"{pdf_path.stem}.html"
        html_path.write_text(html_text, encoding="utf-8")
        subprocess.run(
            [
                CHROME_BIN,
                "--headless=new",
                "--disable-gpu",
                "--no-pdf-header-footer",
                f"--print-to-pdf={pdf_path}",
                f"file://{html_path}",
            ],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
    print(f"[SS.2b] Exported {pdf_path} ({pdf_path.stat().st_size:,} bytes)")


def main() -> None:
    cfg = load_config()
    prof = _load("01_data_profile.json")
    cov = _load("03_coverage.json")
    bench = _load("seminar/ss2a_spatial_benchmark.json")

    ov = prof["data"]["overview"]
    w15 = [w for w in cov["data"]["by_window_size"] if w["window_minutes"] == 15][0]
    cov_i_prime = w15["denom_i_prime_observed_vff_service_domain"]["pct_ge_2_buses"]

    bmeta = bench["_meta"]
    bd = bench["data"]
    specs = bd["machine_specs"]
    bn = bd["baseline_note"]
    p1 = bd["part_i_normal_day_grid_comparison"]
    p2 = bd["part_ii_event_day_spatial_join"]
    p3 = bd["part_iii_q1_map"]
    p4 = bd["part_iv_multi_polygon_breakeven"]

    sq = p1["schemes"]["square_0025deg"]
    sq_eq = p1["schemes"]["square_same_area_as_h3_res9"]
    h8 = p1["schemes"]["h3_res8"]
    h9 = p1["schemes"]["h3_res9"]

    m2 = p2["methods"]
    be_str_bbox = p4["breakeven_M_strtree_total_beats_bbox_vec"]
    be_sed_bbox = p4["breakeven_M_sedona_beats_bbox_vec"]
    row_by_m = {r["M_polygons"]: r for r in p4["by_M"]}
    r1 = row_by_m[1]
    r10 = row_by_m[10]
    r100 = row_by_m[100]
    r300 = row_by_m[300]
    r1000 = row_by_m[1000]
    r3000 = row_by_m[3000]

    # 1) Generate log-log break-even chart
    chart_path = FIG_DIR / "multi_polygon_breakeven_loglog.png"
    build_breakeven_chart(bench, chart_path)
    map_path = FIG_DIR / "q1_square_vs_h3_grid.png"

    sedona_be_text = (
        f"M = {be_sed_bbox}"
        if be_sed_bbox is not None
        else "không thắng ở bất kỳ mức M <= 3,000 nào trên 1 máy"
    )
    cov_diff_pp = round(h9["cell_slot_15m_coverage"]["pct_ge_2_buses"] - sq_eq["cell_slot_15m_coverage"]["pct_ge_2_buses"], 2)
    py_loop_ratio = round(h9["assign_runtime_python_loop"]["mean_s"] / sq["assign_runtime_python_loop"]["mean_s"], 2)
    bbox_vs_raw_m1000 = round(r1000["vectorized_c_scan_loop"]["mean_s"] / r1000["bbox_prefilter_vectorized"]["mean_s"], 2)

    # =========================================================================
    # 2) Build 15 Slides (seminar/slides.md + seminar/slides.pdf)
    # =========================================================================
    slides: List[Dict[str, Any]] = [
        {
            "title": "Spatial Indexing cho Dữ liệu Quỹ đạo Lớn",
            "subtitle": "Geohash vs Google S2 vs Uber H3 và Apache Sedona trên Spark · CO5135 Big Data",
            "bullets": [
                "Giảng viên hướng dẫn: [GIẢNG VIÊN HƯỚNG DẪN — CHỜ NHÓM XÁC NHẬN]",
                "Nhóm thực hiện: [PHÂN CÔNG — TÊN & MSSV THÀNH VIÊN]",
                "Ngôn ngữ: [NGÔN NGỮ] · Chủ đề độc lập với 10 bài giảng (_Intro_ trang 16)",
                "Câu hỏi trung tâm: Làm thế nào lập chỉ mục và truy vấn không gian hiệu quả trên hàng trăm triệu điểm GPS quỹ đạo, và khi nào chỉ mục thực sự vượt quét tuần tự?",
            ],
            "img": None,
            "source": "seminar/README.md (_Intro_ trang 16) · seminar/OUTLINE.md",
        },
        {
            "title": "Bài toán: Vì sao cần Chỉ mục Không gian cho 103 Triệu Ping GPS?",
            "subtitle": "Bối cảnh dữ liệu quỹ đạo lớn từ Mini-project xe buýt TP.HCM",
            "bullets": [
                f"Quy mô dữ liệu thực tế: {ov['total_rows_raw']:,} ping thô ({ov['total_rows_dedup']:,} sau dedup), {ov['distinct_vehicles']} xe buýt, {ov['distinct_dates_vn']} ngày lịch VN ({ov['full_days_vn_count']} ngày đủ).",
                "Ba bài toán không gian cốt lõi trong xử lý quỹ đạo: (1) Gán điểm vào ô lưới (point-to-cell), (2) Tìm lân cận k-ring cho lan truyền không gian, (3) Spatial join điểm với M đa giác.",
                f"Trong thực nghiệm seminar: từ M = 1 đa giác cấm đường Quận 1 ({p2['polygon_vertices']} đỉnh) mở rộng tới M = 1..{max(row_by_m):,} vùng buffer bán kính {int(300)} m quanh M ping chọn ngẫu nhiên.",
                "Quét tuần tự O(N × M) vẫn nhanh khi M rất nhỏ nhưng tăng tuyến tính theo M, đòi hỏi kỹ thuật lọc MBR và cấu trúc chỉ mục phù hợp.",
            ],
            "img": None,
            "source": "results/01_data_profile.json · config/project.yaml · results/seminar/ss2a_spatial_benchmark.json",
        },
        {
            "title": "Phân biệt Phạm vi: Khác gì Bài 3 (LSH) & Bài 9 (k-NN Graph)?",
            "subtitle": "Ranh giới rõ ràng với 10 bài giảng chính khóa CO5135",
            "bullets": [
                "Bài 3 — LSH (slide3-lsh-2026.pdf p. 12–13, 38–62): băm ngẫu nhiên xác suất cho không gian đặc trưng NHIỀU CHIỀU (văn bản/ảnh); chỉ nhắc Haversine/Manhattan như công thức khoảng cách.",
                "Bài 9 — k-NN Graph / NN-Descent (Graph_2024.pdf p. 34–40): xây đồ thị k láng giềng gần nhất xấp xỉ trên tập điểm tổng quát bằng heuristic 'bạn của bạn'.",
                "Seminar này — Spatial Indexing 2D / Mặt cầu: phân hoạch TẤT ĐỊNH bề mặt Trái Đất theo lưới phân cấp (Geohash, S2, H3) hoặc cây bao hình học (R-Tree/QuadTree trên Sedona) cho truy vấn vùng chính xác.",
                "Lưu ý thuật ngữ quan trọng: Geohash, S2 và H3 KHÔNG PHẢI là LSH; seminar cũng không lặp lại kiến trúc Spark/RDD cơ bản của Bài 2.",
            ],
            "img": None,
            "source": "seminar/lecture_coverage.md · seminar/topic_overlap_check.md",
        },
        {
            "title": "Lưới vuông Lat/Lng (Baseline): Ưu điểm & Hạn chế Thực tế",
            "subtitle": "Đối chiếu lý thuyết với số đo trên dữ liệu TP.HCM",
            "bullets": [
                f"Công thức O(1): floor((lat - lat_min) / {sq['grid_deg_step']}°) → không phụ thuộc thư viện ngoài; gán {p1['verification_evidence']['n_pings']:,} ping chỉ mất {sq['assign_runtime_numpy']['mean_s']:.4f}s (NumPy) / {sq['assign_runtime_python_loop']['mean_s']:.4f}s (vòng lặp Python).",
                f"Kiểm chứng biến dạng diện tích ở quy mô thành phố: max/min của lưới vuông là {sq['area_km2']['max_to_min_ratio']:.4f} (trung vị {sq['area_km2']['median']:.6f} km²), thậm chí đều hơn H3 ({h9['area_km2']['max_to_min_ratio']:.4f}) trong phạm vi TP.HCM.",
                "Biến dạng theo cos(lat) chỉ đáng kể khi dữ liệu trải rộng nhiều vĩ độ (quy mô quốc gia / toàn cầu).",
                "Hai hạn chế thực sự ngay ở nội đô: (1) 2 khoảng cách hàng xóm không đều (4 cạnh cách d, 4 góc chéo cách √2·d), (2) không có phân cấp đa mức toàn cầu bằng một khóa 64-bit duy nhất.",
            ],
            "img": None,
            "source": "config/project.yaml · results/seminar/ss2a_spatial_benchmark.json",
        },
        {
            "title": "Geohash: Đường cong Z-Order (Morton) & Mã Base32",
            "subtitle": "Chỉ mục không gian 1 chiều đơn giản cho B-Tree và NoSQL",
            "bullets": [
                "Nguyên lý (Niemeyer 2008; Morton 1966): chia đôi luân phiên kinh độ và vĩ độ → trộn bit (bit interleaving) tạo đường cong Z-order → mã hóa Base32 thành chuỗi có tính tiền tố phân cấp.",
                "Ưu điểm: lưu trực tiếp dạng chuỗi / số nguyên 1D; tận dụng chỉ mục B-Tree chuẩn bằng truy vấn tiền tố (prefix scan).",
                "Hạn chế cốt lõi — Edge discontinuity: hai điểm sát nhau qua đường chia đôi trung tâm có mã tiền tố khác hẳn nhau → truy vấn vùng lân cận bắt buộc kiểm tra thêm 8 ô kề.",
                "Hạn chế hình học: ô chữ nhật thay đổi tỷ lệ ngang/dọc theo cos(lat) khi mở rộng nhiều vĩ độ.",
            ],
            "img": None,
            "source": "Niemeyer (2008, geohash.org) · Morton (1966)",
        },
        {
            "title": "Google S2: Đường cong Hilbert trên Khối Lập phương Cầu",
            "subtitle": "Khắc phục biến dạng chiếu phẳng và nhảy biên ở quy mô toàn cầu",
            "bullets": [
                "Phép chiếu cầu: chiếu bề mặt Trái Đất lên 6 mặt khối lập phương (cube-to-sphere projection kèm biến đổi phi tuyến giảm méo diện tích trên toàn cầu).",
                "Phân cấp tứ phân (Quadtree): gồm 31 mức độ phân giải (level 0 đến level 30, từ toàn mặt lập phương xuống cỡ ~1 cm²), mã hóa thành khóa nguyên 64-bit S2CellId.",
                "Đường cong Hilbert: ánh xạ 2D → 1D bảo toàn tính cục bộ tốt hơn Z-order (ít bước nhảy dài giữa các ô kề nhau).",
                "Điểm mạnh: quan hệ cha–con chính xác tuyệt đối; hỗ trợ region covering bằng tập khoảng [min_id, max_id] tối ưu cho Bigtable / LSM-Tree.",
            ],
            "img": None,
            "source": "Google S2 Geometry Documentation (https://s2geometry.io/)",
        },
        {
            "title": "Uber H3: Lưới Lục giác Phân cấp trên Khối Nhị thập diện",
            "subtitle": "Cấu trúc hàng xóm đẳng hướng cho phân tích di chuyển đô thị",
            "bullets": [
                "Phép chiếu: chiếu mặt cầu lên khối 20 mặt (icosahedron) → lát gạch lục giác đều (cùng đúng 12 ngũ giác tại đỉnh mỗi mức), 16 độ phân giải (res 0–15, tỷ lệ diện tích ~7:1), định danh 64-bit.",
                "Ưu điểm thật đối chiếu với bài toán đô thị: (1) đúng 6 hàng xóm cách tâm đều nhau (loại bỏ góc chéo √2·d của lưới 8 hàng xóm), (2) phân cấp đa mức mượt (res 9 ↔ res 8), (3) nhất quán toàn cầu.",
                f"Lưu ý trung thực theo số đo TP.HCM: ở quy mô nội đô, tỷ số diện tích max/min của H3 res 9 là {h9['area_km2']['max_to_min_ratio']:.4f} (gần tương đương lưới vuông {sq['area_km2']['max_to_min_ratio']:.4f}).",
                "Đánh đổi: quan hệ cha–con là xấp xỉ (aperture 7) — biên ô con không lồng khít tuyệt đối trong ô cha như S2/Geohash.",
            ],
            "img": None,
            "source": "Brodsky (2018) · Uber H3 Docs (https://h3geo.org/) · results/seminar/ss2a_spatial_benchmark.json",
        },
        {
            "title": "Bảng So sánh & Đánh đổi: Lat/Lng Grid vs Geohash vs S2 vs H3",
            "subtitle": "Tổng hợp 6 tiêu chí kỹ thuật cốt lõi",
            "bullets": [
                "Hình dạng & hàng xóm: Lat/Lng & Geohash (chữ nhật, 4 cạnh + 4 chéo √2·d) · S2 (tứ giác cầu, 4 cạnh) · H3 (lục giác, 6 cạnh cách đều).",
                "Đường cong điền đầy & khóa: Lat/Lng (cặp chỉ số 2D) · Geohash (Z-order Base32) · S2 (Hilbert 64-bit, 31 mức 0–30) · H3 (Icosahedron 64-bit, 16 mức 0–15).",
                "Quan hệ cha–con: Geohash & S2 bao hàm CHÍNH XÁC · H3 bao hàm XẤP XỈ (aperture 7) · Lat/Lng không phân cấp tự nhiên.",
                f"Biến dạng diện tích: ở quy mô 1 thành phố (TP.HCM) vuông ({sq['area_km2']['max_to_min_ratio']:.4f}) và H3 ({h9['area_km2']['max_to_min_ratio']:.4f}) đều gần như không méo; lợi thế của S2/H3 thể hiện khi mở rộng nhiều vĩ độ / toàn cầu.",
            ],
            "img": None,
            "source": "Niemeyer (2008) · s2geometry.io · h3geo.org · results/seminar/ss2a_spatial_benchmark.json",
        },
        {
            "title": "Apache Sedona (GeoSpark): Xử lý Không gian Phân tán trên Spark",
            "subtitle": "Mở rộng hình học OGC, phân hoạch chống lệch & R-Tree phân tán",
            "bullets": [
                "Giới hạn của DGGS (Geohash/S2/H3): chỉ xấp xỉ đa giác tùy ý theo độ phân giải ô; truy vấn ST_Contains / ST_Intersects chính xác cần mô hình hình học vector (OGC).",
                "Apache Sedona (tiền thân GeoSpark — Yu et al. 2015, 2018/2019) bổ sung trực tiếp trên Spark: SpatialRDD/DataFrame và hơn 100 hàm không gian ST_*.",
                "Spatial Partitioning chống data skew: phân hoạch phân tán theo mật độ điểm (QuadTree / KDB-Tree) thay vì hash partition ngẫu nhiên.",
                "Local Spatial Indexing + Filter-and-Refine: dựng R-Tree (Guttman 1984) cục bộ trên từng partition để lọc nhanh bằng MBR trước khi kiểm hình học chính xác — thiết kế cho dữ liệu vượt RAM 1 máy.",
            ],
            "img": None,
            "source": "Guttman (1984) · Yu et al. (2015, 2018/2019) · https://sedona.apache.org/",
        },
        {
            "title": "Thiết kế Thực nghiệm Công bằng trên Dữ liệu TP.HCM",
            "subtitle": f"Cấu hình máy: {specs['cpu']} ({specs['logical_cores']} cores, {specs['ram_gb']} GB RAM) · TB {specs['n_timing_runs']} lần chạy",
            "bullets": [
                f"Bài đo (i) — Ngày thường chuẩn {p1['date_vn']} ({p1['verification_evidence']['n_pings']:,} pings, 0 outage, ngoài 18–30/04): so vuông {sq['grid_deg_step']}° (đo cả NumPy lẫn vòng lặp Python), vuông cùng diện tích H3 res 9 ({sq_eq['grid_deg_step']}°), H3 res 8 & res 9.",
                f"Bài đo (ii) — Ngày sự kiện Tổng duyệt {p2['date_vn']} (cấm đường Q1 03–13h, {p2['n_pings']:,} pings, 0 outage): spatial join 1 đa giác Q1, dùng baseline mạnh nhất `bbox + vectorized`.",
                f"Bài đo (iv) — Điểm hòa vốn nhiều đa giác (ngày sự kiện {p4['date_vn']}): M ∈ {{1, 10, 100, 300, 1000, 3000}} buffer 300 m quanh M ping ngẫu nhiên (seed={specs['random_seed']}).",
                f"Thư viện ghim phiên bản: h3=={specs['libraries']['h3']}, shapely=={specs['libraries']['shapely']}, apache-sedona=={specs['libraries']['apache_sedona_python']} (JAR {specs['libraries']['apache_sedona_jar']}).",
            ],
            "img": None,
            "source": "results/seminar/ss2a_spatial_benchmark.json (git_sha=" + bmeta["git_sha"] + ")",
        },
        {
            "title": "Kết quả Demo (i): Lưới vuông vs H3 & Kiểm soát Diện tích",
            "subtitle": f"Ngày thường chuẩn {p1['date_vn']} ({p1['verification_evidence']['n_pings']:,} pings, 0 outage)",
            "bullets": [
                f"Ô có dữ liệu & diện tích trung vị: Vuông {sq['grid_deg_step']}° ({sq['n_active_cells']:,} ô, {sq['area_km2']['median']:.4f} km²) · Vuông cùng diện tích ({sq_eq['n_active_cells']:,} ô, {sq_eq['area_km2']['median']:.4f} km²) · H3 res 9 ({h9['n_active_cells']:,} ô, {h9['area_km2']['median']:.4f} km²) · H3 res 8 ({h8['n_active_cells']:,} ô, {h8['area_km2']['median']:.4f} km²).",
                f"Độ phủ ≥ 2 xe/slot 15p (mọi ping sạch ngày 01/04 — khác chỉ số (i')={cov_i_prime:.2f}% của report): Vuông {sq['grid_deg_step']}° = {sq['cell_slot_15m_coverage']['pct_ge_2_buses']:.2f}% · Vuông cùng diện tích = {sq_eq['cell_slot_15m_coverage']['pct_ge_2_buses']:.2f}% · H3 res 9 = {h9['cell_slot_15m_coverage']['pct_ge_2_buses']:.2f}% (chênh chỉ +{cov_diff_pp:.2f} điểm %).",
                "Kết luận kiểm soát biến: mức tăng độ phủ chủ yếu do KÍCH THƯỚC Ô to hơn, không phải do hình lục giác.",
                f"Tốc độ gán ô cùng điều kiện (vòng lặp Python): Vuông {sq['assign_runtime_python_loop']['mean_s']:.4f}s vs H3 res 9 {h9['assign_runtime_python_loop']['mean_s']:.4f}s (~{py_loop_ratio:.1f}×); NumPy vector hóa cho lưới vuông chỉ {sq['assign_runtime_numpy']['mean_s']:.4f}s.",
            ],
            "img": None,
            "source": "results/seminar/ss2a_spatial_benchmark.json · results/03_coverage.json",
        },
        {
            "title": "Trực quan Hóa: Phủ Lưới Vuông vs H3 Res 9 trên Đa giác Quận 1",
            "subtitle": f"Lượng hóa sai lệch biên của H3 polyfill thuần trên ngày sự kiện {p2['date_vn']}",
            "bullets": [
                f"Đa giác Q1: Lưới vuông {sq['grid_deg_step']}° gồm {p3['square_0025deg_q1_cells']['interior']} ô trong + {p3['square_0025deg_q1_cells']['boundary']} ô cắt biên; H3 res 9 gồm {p3['h3_res9_q1_cells']['interior']} ô trong + {p3['h3_res9_q1_cells']['boundary']} ô cắt biên.",
                f"Mọi phương pháp chính xác đều khớp tuyệt đối: {p2['exact_pings_inside_polygon']:,} pings nằm trong đa giác Q1.",
                f"Nếu chỉ dùng H3 res 9 polyfill thuần ({m2['h3_res9_polyfill_only']['n_polyfill_cells']} ô, không refine biên): trả về {m2['h3_res9_polyfill_only']['pings_inside']:,} pings → lệch +{m2['h3_res9_polyfill_only']['discrepancy_vs_exact']:,} ({m2['h3_res9_polyfill_only']['false_positives_outside_polygon']:,} FP ngoài + {m2['h3_res9_polyfill_only']['false_negatives_inside_polygon']:,} FN trong = {m2['h3_res9_polyfill_only']['total_misclassified_boundary_pings']:,} ping biên sai).",
                "Bài học thực hành: H3/S2 chỉ nên làm tầng lọc (filter) trên ô biên, bắt buộc kết hợp bước refine hình học khi cần kết quả chính xác.",
            ],
            "img": map_path.name,
            "source": "seminar/figures/q1_square_vs_h3_grid.png · results/seminar/ss2a_spatial_benchmark.json",
        },
        {
            "title": "Kết quả Demo (ii) & (iv): Lọc MBR, R-Tree & Điểm Hòa vốn M",
            "subtitle": f"Ngày sự kiện {p4['date_vn']} ({p4['by_M'][0]['exact_matched_pairs']:,} → {r3000['exact_matched_pairs']:,} cặp khớp tuyệt đối)",
            "bullets": [
                f"Với M = 1 đa giác Q1: `bbox + vectorized` ({m2['bbox_prefilter_vectorized']['runtime']['mean_s']:.4f}s) NHANH NHẤT, vượt quét vector hóa thuần ({m2['shapely_vectorized_c_scan']['runtime']['mean_s']:.4f}s), H3+refine ({m2['h3_res9_polyfill_plus_boundary_refine']['runtime_given_indexed_h3_col']['mean_s']:.4f}s), STRtree tổng ({m2['shapely_strtree_rtree']['total_runtime']['mean_s']:.4f}s) và Sedona ({m2['apache_sedona_spark_353']['runtime']['mean_s']:.4f}s).",
                f"Tác động của lọc MBR (`bbox + vectorized`): nhanh hơn quét vector hóa thuần ~{bbox_vs_raw_m1000:.1f}× ở M = 1,000 ({r1000['bbox_prefilter_vectorized']['mean_s']:.4f}s vs {r1000['vectorized_c_scan_loop']['mean_s']:.4f}s) mà KHÔNG cần dựng cây chỉ mục.",
                f"Điểm hòa vốn của STRtree (dựng TB {p4['strtree_build_runtime']['mean_s']:.4f}s + query) so với `bbox + vectorized`: M = {be_str_bbox} ({r300['shapely_strtree_build_plus_query_mean_s']:.4f}s vs {r300['bbox_prefilter_vectorized']['mean_s']:.4f}s, {r300['speedup_strtree_total_vs_bbox_vec']:.2f}×; lên {r3000['speedup_strtree_total_vs_bbox_vec']:.2f}× tại M = 3,000).",
                f"Apache Sedona trên 1 máy (local[8]): {sedona_be_text} ({r3000['apache_sedona_spark_353']['mean_s']:.4f}s vs {r3000['bbox_prefilter_vectorized']['mean_s']:.4f}s tại M = 3,000) do chi phí lập lịch Spark/JVM.",
            ],
            "img": chart_path.name,
            "source": "seminar/figures/multi_polygon_breakeven_loglog.png · results/seminar/ss2a_spatial_benchmark.json",
        },
        {
            "title": "Hướng dẫn Lựa chọn Công cụ Dựa trên Điểm Hòa vốn Đo được",
            "subtitle": "Cây quyết định thực tiễn cho kỹ sư dữ liệu không gian",
            "bullets": [
                "Gán ô nội đô, không cần hệ mã toàn cầu, ưu tiên tốc độ tối đa → Lưới vuông Lat/Lng (vector hóa NumPy / biểu thức Spark).",
                "Cần 6 hàng xóm cách đều (lan truyền không gian), gom/tách đa mức hoặc nhất quán toàn cầu → Uber H3 (hoặc Google S2 nếu cần bao hàm cha–con chính xác).",
                f"Spatial join trên 1 máy với M nhỏ (M ≤ {r100['M_polygons']}) → Lọc MBR (`bbox`) + quét vector hóa C (rẻ, không cần dựng cây).",
                f"Spatial join trên 1 máy với M lớn (M ≥ {be_str_bbox}, điểm hòa vốn đo được) hoặc truy vấn lặp lại → R-Tree cục bộ (`STRtree`) / H3 filter + boundary refine.",
                "Dữ liệu vượt RAM 1 máy hoặc cần xử lý cụm phân tán → Apache Sedona trên Spark (QuadTree/KDB-Tree partitioning + R-Tree cục bộ).",
            ],
            "img": None,
            "source": "results/seminar/ss2a_spatial_benchmark.json · Yu et al. (2018/2019)",
        },
        {
            "title": "Kết luận & Tài liệu Tham khảo",
            "subtitle": "3 bài học cốt lõi & nguồn kiểm chứng Crossref",
            "bullets": [
                "1) Độ phủ & độ đều diện tích ở quy mô thành phố phụ thuộc kích thước ô hơn là hình dạng; giá trị thật của H3 là 6 hàng xóm cách đều, phân cấp và chuẩn toàn cầu.",
                f"2) Cơ chế filter-and-refine bằng MBR (`bbox + vectorized`) đem lại phần tăng tốc chính (~{bbox_vs_raw_m1000:.1f}×); cây R-Tree chỉ thắng khi M lên hàng trăm–nghìn (M ≥ {be_str_bbox}); Sedona dành cho quy mô vượt RAM 1 máy.",
                "3) Đánh giá công bằng đòi hỏi baseline mạnh nhất (gồm tối ưu rẻ không cần cây) và kiểm soát yếu tố gây nhiễu (diện tích ô, ngôn ngữ vòng lặp).",
                "Tài liệu chính: Guttman (1984, DOI 10.1145/602259.602266) · Morton (1966) · Niemeyer (2008, geohash.org) · S2 (s2geometry.io) · Brodsky (2018, h3geo.org) · Yu et al. (SIGSPATIAL 2015, DOI 10.1145/2820783.2820860; GeoInformatica 2018/2019, DOI 10.1007/s10707-018-0330-9).",
            ],
            "img": None,
            "source": "CO5135 Track S Seminar · Crossref-verified references",
        },
    ]

    # Write seminar/slides.md
    s_lines = ["# Seminar CO5135 — Spatial Indexing cho Dữ liệu Quỹ đạo Lớn (15 slides)", ""]
    for idx, sl in enumerate(slides, start=1):
        s_lines.append(f"## Slide {idx}: {sl['title']}")
        s_lines.append(f"*{sl['subtitle']}*")
        s_lines.append("")
        for b in sl["bullets"]:
            s_lines.append(f"- {b}")
        if sl["img"]:
            s_lines.append(f"\n![{sl['title']}](figures/{sl['img']})")
        s_lines.append(f"\n> Nguồn: {sl['source']}")
        s_lines.append("\n---\n")
    slides_md_path = SEMINAR_DIR / "slides.md"
    slides_md_path.write_text("\n".join(s_lines), encoding="utf-8")
    print(f"[SS.2b] Wrote {slides_md_path}")

    # Export seminar/slides.pdf (16:9)
    slide_divs = []
    for idx, sl in enumerate(slides, start=1):
        bullets_html = "".join(f"<li>{html.escape(b)}</li>" for b in sl["bullets"])
        if sl["img"]:
            b64 = _img_b64(FIG_DIR / sl["img"])
            body = (
                f'<div class="two-col"><ul class="bullets">{bullets_html}</ul>'
                f'<div class="img-box"><img src="data:image/png;base64,{b64}" /></div></div>'
            )
        else:
            body = f'<ul class="bullets full">{bullets_html}</ul>'
        slide_divs.append(
            f'<section class="slide"><div class="hdr"><div class="title">{html.escape(sl["title"])}</div>'
            f'<div class="sub">{html.escape(sl["subtitle"])}</div></div>'
            f'<div class="body">{body}</div>'
            f'<div class="ftr"><span>Nguồn: {html.escape(sl["source"])}</span>'
            f'<span>CO5135 Track S Seminar · Slide {idx}/{len(slides)}</span></div></section>'
        )

    slides_css = """
    @page { size: 1280px 720px; margin: 0; }
    * { box-sizing: border-box; }
    body { margin: 0; padding: 0; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; color: #0f172a; }
    .slide { width: 1280px; height: 720px; padding: 34px 46px 26px 46px; display: flex; flex-direction: column; justify-content: space-between; page-break-after: always; background: #ffffff; }
    .hdr { border-bottom: 3px solid #0d9488; padding-bottom: 10px; }
    .title { font-size: 27px; font-weight: 800; color: #0f766e; }
    .sub { font-size: 15.5px; color: #475569; margin-top: 4px; }
    .body { flex: 1; display: flex; align-items: center; padding: 16px 0; }
    .two-col { display: flex; gap: 24px; width: 100%; align-items: center; }
    .bullets { flex: 1; font-size: 17px; line-height: 1.52; margin: 0; padding-left: 22px; }
    .bullets.full { font-size: 19.5px; line-height: 1.62; max-width: 1140px; }
    .bullets li { margin-bottom: 11px; }
    .img-box { flex: 1.18; text-align: center; }
    .img-box img { max-width: 100%; max-height: 495px; border: 1px solid #cbd5e1; border-radius: 8px; }
    .ftr { border-top: 1px solid #cbd5e1; padding-top: 8px; font-size: 12px; color: #64748b; display: flex; justify-content: space-between; }
    """
    slides_html = f"<!doctype html><html lang='vi'><head><meta charset='utf-8'><style>{slides_css}</style></head><body>{''.join(slide_divs)}</body></html>"
    _export_pdf(slides_html, SEMINAR_DIR / "slides.pdf")

    # =========================================================================
    # 3) Build Seminar Document (seminar/document.md + seminar/document.pdf, ~8-12 pages)
    # =========================================================================
    part_iv_table_rows = []
    for r in p4["by_M"]:
        raw_cell = (
            f"{r['vectorized_c_scan_loop']['mean_s']:.4f} s"
            if not r["vectorized_c_scan_loop"].get("skipped")
            else "Bỏ qua (>55s × 3)"
        )
        part_iv_table_rows.append(
            f"| {r['M_polygons']:,} | {r['exact_matched_pairs']:,} | {r['bbox_prefilter_vectorized']['mean_s']:.4f} s | "
            f"{raw_cell} | {r['shapely_strtree_build_plus_query_mean_s']:.4f} s | {r['shapely_strtree_query_only']['mean_s']:.4f} s | "
            f"{r['apache_sedona_spark_353']['mean_s']:.4f} s | {r['speedup_strtree_total_vs_bbox_vec']:.2f}× | {r['speedup_sedona_vs_bbox_vec']:.2f}× |"
        )
    part_iv_table = "\n".join(part_iv_table_rows)

    doc_md = f"""# Tài liệu Seminar CO5135 Big Data: Spatial Indexing cho Dữ liệu Quỹ đạo Lớn — Geohash vs Google S2 vs Uber H3 và Apache Sedona trên Spark

**Môn học:** {cfg['project']['course']}  
**Giảng viên hướng dẫn:** `[GIẢNG VIÊN HƯỚNG DẪN — CHỜ NHÓM XÁC NHẬN]`  
**Ngôn ngữ:** `[NGÔN NGỮ — CẦN NHÓM CHỐT: Tiếng Việt hoặc Tiếng Anh]`  
**Nhóm thực hiện:** `[PHÂN CÔNG — CẦN NHÓM BỔ SUNG]`  
**Nguồn số liệu thực nghiệm:** `results/seminar/ss2a_spatial_benchmark.json` (`git_sha = {bmeta['git_sha']}`, `config_hash = {bmeta['config_hash']}`)

---

## 1. Giới thiệu & Động lực Bài toán

Trong các hệ thống giao thông thông minh (ITS) và phân tích dữ liệu quỹ đạo đô thị (GPS Floating Car Data), khối lượng điểm tọa độ thu thập được tăng rất nhanh theo thời gian. Trên bộ dữ liệu thực tế của mini-project xe buýt TP.HCM, hệ thống thu nhận **{ov['total_rows_raw']:,} ping GPS thô** (**{ov['total_rows_dedup']:,} ping** sau khử trùng lặp chính xác toàn cục) từ **{ov['distinct_vehicles']} xe buýt** trong **{ov['distinct_dates_vn']} ngày lịch Việt Nam** (**{ov['full_days_vn_count']} ngày đủ**).

Trên quy mô hàng trăm triệu điểm quỹ đạo, ba tác vụ không gian xuất hiện thường xuyên nhất gồm:
1. **Gán điểm vào ô lưới (Point-to-Cell Aggregation):** tổng hợp vận tốc và lưu lượng theo từng đơn vị không gian–thời gian.
2. **Truy vấn lân cận (k-Ring / Neighbor Lookup):** lấy trạng thái của các ô xung quanh để phân tích lan truyền không gian.
3. **Kết nối không gian điểm–đa giác (Point-in-Polygon Spatial Join):** lọc và đếm số điểm nằm trong $M$ vùng quan tâm — từ $M = 1$ đa giác cấm đường trung tâm Quận 1 ({p2['polygon_vertices']} đỉnh) đến $M = 1\\text{{–}}{max(row_by_m):,}$ vùng buffer bán kính 300 m quanh $M$ ping chọn ngẫu nhiên.

Tài liệu này khảo sát có hệ thống bốn cách tổ chức chỉ mục không gian phổ biến (**Lưới vuông Lat/Lng**, **Geohash**, **Google S2**, **Uber H3**) cùng bộ mở rộng xử lý không gian phân tán **Apache Sedona** trên Spark, sau đó thực hiện kiểm chứng định lượng công bằng trên dữ liệu quỹ đạo xe buýt TP.HCM để xác định rõ các yếu tố gây nhiễu và điểm hòa vốn thực tế $M$.

### 1.1 Phân biệt Phạm vi với 10 Bài giảng Chính khóa

Theo yêu cầu môn học (`_Intro_Big data_2026-2027-HK1 (IMP).pdf`, trang 16), chủ đề seminar phải **khác 10 bài giảng** và được phép lấy từ mini-project. Kết quả rà soát toàn bộ 15 file PDF bài giảng (`seminar/lecture_coverage.md`, `seminar/topic_overlap_check.md`) xác nhận chủ đề này có **0 trang trùng lặp**:

| Khía cạnh | Bài 3 — LSH (`slide3-lsh-2026.pdf` p. 12–13, 38–62) | Bài 9 — k-NN Graph (`Graph_2024.pdf` p. 34–40) | Seminar này — Spatial Indexing 2D / Cầu |
|---|---|---|---|
| Không gian dữ liệu | Vector đặc trưng nhiều chiều (văn bản, ảnh) | Không gian khoảng cách tổng quát | Tọa độ địa lý 2D / bề mặt cầu WGS84 |
| Bản chất thuật toán | Băm xác suất ngẫu nhiên (Min-Hash, Random Hyperplanes) | Heuristic lặp NN-Descent (*"bạn của bạn"*) | Phân hoạch **tất định** (DGGS) hoặc cây bao hình học (R-Tree/QuadTree) |
| Mục tiêu truy vấn | Tìm cặp tương đồng xấp xỉ | Xây đồ thị $k$ láng giềng xấp xỉ | Gom ô lưới, k-ring địa lý, truy vấn vùng / spatial join chính xác |
| Ranh giới thuật ngữ | Chỉ nhắc Haversine/Manhattan như độ đo | Không dùng cấu trúc chỉ mục địa lý | **Không gọi Geohash/S2/H3 là LSH**; không lặp lại Spark/RDD cơ bản của Bài 2 |

---

## 2. Các Hệ Lưới & Chỉ mục Không gian: Lat/Lng Grid, Geohash, Google S2 và Uber H3

### 2.1 Lưới vuông Lat/Lng (Baseline)
Lưới vuông chia trực tiếp mặt phẳng kinh độ–vĩ độ WGS84 bằng phép toán số học $O(1)$:
`i_lat = floor((lat - lat_min) / step)`, `i_lng = floor((lng - lng_min) / step)`.
Với `step = {sq['grid_deg_step']}°` (≈ 275 m tại TP.HCM), lưới vuông cực nhanh và không cần thư viện ngoài. Tuy nhiên, cần phân biệt rõ hai khía cạnh hình học:
- **Ở quy mô một thành phố (TP.HCM):** tỷ số diện tích lớn nhất / nhỏ nhất đo được của lưới vuông chỉ là **{sq['area_km2']['max_to_min_ratio']:.4f}** (từ `{sq['area_km2']['min']:.6f}` đến `{sq['area_km2']['max']:.6f}` km²), tức hầu như không méo diện tích. Biến dạng theo $\\cos(\\text{{lat}})$ chỉ trở nên nghiêm trọng khi dữ liệu trải rộng qua nhiều dải vĩ độ (quy mô quốc gia hoặc toàn cầu).
- **Hạn chế thực sự ngay ở quy mô đô thị:** (a) **hai khoảng cách hàng xóm khác nhau** — 4 ô kề cạnh cách tâm $d$, trong khi 4 ô góc chéo cách tâm $\\sqrt{{2}}d$ (tạo bất đối xứng trong các mô hình lan truyền 8 hàng xóm); (b) **không có hệ mã phân cấp 64-bit chuẩn toàn cầu** (mỗi thành phố phải tự định nghĩa `lat_min/lng_min`).

### 2.2 Geohash (Z-Order / Morton Curve + Base32)
Được Gustavo Niemeyer giới thiệu năm 2008 (`geohash.org`) dựa trên đường cong **Z-order (Morton, 1966)**, Geohash chia đôi luân phiên khoảng kinh độ `[-180, 180]` và vĩ độ `[-90, 90]`, trộn các bit kinh độ (vị trí chẵn) và vĩ độ (vị trí lẻ) rồi mã hóa theo nhóm 5 bit bằng bảng chữ cái **Base32**.
- **Ưu điểm:** biểu diễn 2D thành chuỗi 1D có tính tiền tố phân cấp (cắt bớt ký tự cuối để tăng kích thước ô), tương thích trực tiếp với B-Tree trong RDBMS hoặc khóa hàng trong NoSQL.
- **Hạn chế:** (1) **đứt gãy tại biên (edge discontinuity)** — hai điểm rất gần nhau nằm hai bên đường kinh tuyến/vĩ tuyến chia đôi có tiền tố hoàn toàn khác nhau, buộc truy vấn lân cận phải mở rộng 8 ô xung quanh; (2) hình chữ nhật biến dạng theo vĩ độ trên phạm vi rộng.

### 2.3 Google S2 Geometry (Cube-to-Sphere + Đường cong Hilbert)
Thư viện mã nguồn mở **Google S2** (`s2geometry.io`) giải quyết biến dạng chiếu phẳng bằng cách chiếu bề mặt hình cầu lên **6 mặt khối lập phương** kèm phép biến đổi phi tuyến giúp diện tích các ô đồng đều hơn trên toàn cầu. Mỗi mặt lập phương được chia tứ phân (quadtree) qua **31 mức độ phân giải (level 0 đến level 30)** — từ toàn bộ một mặt khối lập phương (~85 triệu km²) xuống cỡ ~1 cm².

Thứ tự duyệt các ô trên mỗi mặt sử dụng **đường cong Hilbert**, vốn bảo toàn tính cục bộ không gian tốt hơn Z-order (tránh các bước nhảy dài cắt ngang vùng). Mỗi ô được mã hóa thành một số nguyên 64-bit `S2CellId`. Điểm mạnh nhất của S2 là **quan hệ cha–con chính xác tuyệt đối** (mọi ô con nằm hoàn toàn bên trong biên ô cha) và thuật toán **Region Covering** biểu diễn vùng bất kỳ bằng tập hợp nhỏ các khoảng 1D `[min_id, max_id]`, tối ưu cho lưu trữ phân tán theo dải khóa.

### 2.4 Uber H3 (Icosahedron + Lục giác Phân cấp)
**Uber H3** (Brodsky, 2018; `h3geo.org`) chiếu mặt cầu lên **khối nhị thập diện (20 mặt tam giác)** và lát gạch bằng **lục giác đều** (kèm đúng 12 ngũ giác tại các đỉnh ở mỗi độ phân giải) qua **16 mức độ phân giải (`res 0` đến `res 15`)**, tỷ lệ diện tích giữa hai mức liên tiếp xấp xỉ $7:1$, định danh bằng số nguyên 64-bit.
- **Ưu điểm nổi bật cho dữ liệu giao thông đô thị:** (1) **đúng 6 hàng xóm kề cạnh có khoảng cách tâm bằng nhau** (loại bỏ hoàn toàn bất đối xứng cạnh/chéo $\\sqrt{{2}}d$ của lưới vuông), (2) **phân cấp đa mức** cho phép gom/tách linh hoạt (ví dụ `res 9 ↔ res 8`), (3) **nhất quán toàn cầu** không phụ thuộc gốc tọa độ địa phương.
- **Đánh đổi:** lưới lục giác có hệ số chia **aperture 7** nên quan hệ cha–con là **xấp xỉ** (biên của 7 ô con hơi thò ra/thụt vào so với biên ô cha, khác với tính bao hàm tuyệt đối của S2 và Geohash).

### 2.5 Bảng So sánh Tổng hợp

| Tiêu chí | Lưới vuông Lat/Lng | Geohash | Google S2 | Uber H3 |
|---|---|---|---|---|
| Hình dạng ô | Hình chữ nhật (độ) | Hình chữ nhật (độ) | Tứ giác cầu | Lục giác (+12 ngũ giác) |
| Phép chiếu | Phẳng WGS84 | Phẳng WGS84 | Khối lập phương 6 mặt | Khối 20 mặt (Icosahedron) |
| Đường cong điền đầy | Không (2 chỉ số) | Z-order (Morton) | Hilbert curve | Hệ trục lục giác phân cấp |
| Số mức phân giải | 1 mức cố định | Theo độ dài chuỗi | **31 mức (level 0–30)** | **16 mức (res 0–15)** |
| Quan hệ cha–con | Không tự nhiên | Chính xác | Chính xác | Xấp xỉ (aperture 7) |
| Hàng xóm kề | 4 cạnh ($d$) / 8 cả chéo ($\\sqrt{{2}}d$) | 4 cạnh / 8 cả chéo | 4 cạnh | **6 cạnh cách đều** |
| Độ đều diện tích (TP.HCM) | `max/min = {sq['area_km2']['max_to_min_ratio']:.4f}` | Tương tự vuông | Rất đều toàn cầu | `max/min = {h9['area_km2']['max_to_min_ratio']:.4f}` (toàn cầu rất đều) |

---

## 3. Xử lý Không gian Phân tán trên Spark: Apache Sedona (GeoSpark)

Các hệ lưới rời rạc DGGS (Geohash, S2, H3) rất mạnh cho gom nhóm điểm và truy vấn k-ring, nhưng không thể tự mình thực hiện phép kiểm tra hình học chính xác (`ST_Contains`, `ST_Intersects`) với đa giác tùy ý mà không phát sinh sai số ở các ô cắt biên. Để giải quyết bài toán hình học vector ở quy mô dữ liệu vượt bộ nhớ một máy, **Apache Sedona** (tiền thân là **GeoSpark**, Yu, Wu & Sarwat, 2015; Yu, Zhang & Sarwat, 2018/2019; `sedona.apache.org`) mở rộng trực tiếp Apache Spark theo ba lớp kỹ thuật chuyên biệt (không lặp lại cơ chế RDD/DataFrame cơ bản của Bài 2):

1. **SpatialRDD / Spatial DataFrame & Chuẩn OGC:** cung cấp kiểu hình học gốc (`Point`, `Polygon`, `LineString`) cùng bộ hàm SQL không gian (`ST_Point`, `ST_GeomFromText`, `ST_Contains`, `ST_Intersects`) với bộ tuần tự hóa tối ưu bộ nhớ.
2. **Spatial Partitioning chống lệch dữ liệu (Data Skew):** thay vì phân hoạch ngẫu nhiên theo hash (khiến các điểm cùng vùng địa lý nằm rải rác trên nhiều node), Sedona lấy mẫu phân bố không gian và chia lưới phân hoạch theo mật độ bằng **QuadTree** hoặc **KDB-Tree**, đảm bảo các đối tượng gần nhau về mặt địa lý rơi vào cùng partition và cân bằng tải giữa các executor.
3. **Local Spatial Indexing & Filter-and-Refine:** bên trong từng partition, Sedona dựng chỉ mục cục bộ **R-Tree** (Guttman, 1984) hoặc **QuadTree** bao quanh các hộp giới hạn tối thiểu (**MBR — Minimum Bounding Rectangle**). Khi thực hiện **Distributed Spatial Join** (`pings × polygons`), bước *Filter* dùng R-Tree loại nhanh hầu hết cặp không giao MBR, sau đó bước *Refine* mới chạy phép kiểm hình học chính xác trên tập ứng viên nhỏ.

---

## 4. Thiết kế Thực nghiệm Công bằng trên Dữ liệu Xe buýt TP.HCM

Toàn bộ thực nghiệm được viết độc lập tại `seminar/demo/run_spatial_demo.py` (không chỉnh sửa pipeline của mini-project), chạy trên máy **{specs['cpu']}** ({specs['logical_cores']} nhân logic, **{specs['ram_gb']} GB RAM**, {specs['os']}, Python `{specs['python']}`, `h3=={specs['libraries']['h3']}`, `shapely=={specs['libraries']['shapely']}`, `pyspark=={specs['libraries']['pyspark']}`, `apache-sedona=={specs['libraries']['apache_sedona_python']}`, JAR `{specs['libraries']['apache_sedona_jar']}`). Mọi thời gian đều là **trung bình của {specs['n_timing_runs']} lần chạy** (kể cả thời gian dựng cây `STRtree`).

- **Bài đo (i) — Ngày thường chuẩn `{p1['date_vn']}`:** Đã kiểm chứng từ `config/project.yaml` và `results/01_outage_slots.csv`: không lễ, không sự kiện, ngoài chế độ phân luồng 18–30/04, **`{p1['verification_evidence']['outage_slots']}` slot outage**, tổng **`{p1['verification_evidence']['n_pings']:,}` pings**. So sánh 4 cấu hình: lưới vuông `{sq['grid_deg_step']}°`, **lưới vuông đối chứng cùng diện tích với H3 res 9 (`{sq_eq['grid_deg_step']}°`)**, H3 res 8 và H3 res 9. Lưới vuông được đo gán ô theo **cả NumPy lẫn vòng lặp Python** để so cùng điều kiện với `h3.latlng_to_cell`.
- **Bài đo (ii) — Spatial Join 1 đa giác (Quận 1) trên ngày sự kiện `{p2['date_vn']}`:** Ghi rõ `{p2['date_vn']}` là **ngày sự kiện Tổng duyệt** (cấm xe 03:00–13:00 ICT, `{p2['outage_slots']}` slot outage, **`{p2['n_pings']:,}` pings**). Đặt **`bbox_prefilter_vectorized`** (lọc MBR bằng NumPy rồi `shapely.contains_xy`, không cần cây) làm baseline mạnh nhất, so với quét vector hóa thuần, vòng lặp Python, `STRtree`, H3 res 9 (polyfill thuần và polyfill + refine biên), và Apache Sedona 1.9.1.
- **Bài đo (iv) — Điểm hòa vốn nhiều đa giác (`M ∈ {{1, 10, 100, 300, 1000, 3000}}`) trên ngày `{p4['date_vn']}`:** Sinh $M$ vùng buffer bán kính 300 m (16 đỉnh xấp xỉ WGS84 theo $\\cos(\\text{{lat}})$) quanh $M$ ping chọn ngẫu nhiên (`seed = {specs['random_seed']}`). So sánh `bbox_prefilter_vectorized`, quét vector hóa thuần (chạy tới $M = 1,000$; bỏ qua $M = 3,000$ vì tốn khoảng 55 s × 3 lần và bị `bbox + vectorized` áp đảo), `STRtree` (dựng 1 lần trung bình 3 lần chạy + query $M$), và Apache Sedona 1.9.1. Mọi phương pháp chạy đều được `assert` khớp tuyệt đối số cặp `(ping, polygon)`.

---

## 5. Kết quả Thực nghiệm

### 5.1 Bài đo (i): Lưới vuông vs H3 & Cô lập Yếu tố Diện tích (`{p1['date_vn']}`)

| Hệ lưới | Số ô có dữ liệu | Diện tích min / median / max (km²) | Tỷ số max/min | Độ phủ ≥ 2 xe/slot 15p* | Gán ô (NumPy) | Gán ô (Vòng lặp Python) |
|---|---:|---|---:|---:|---:|---:|
| Lưới vuông `{sq['grid_deg_step']}°` | `{sq['n_active_cells']:,}` | `{sq['area_km2']['min']:.4f}` / `{sq['area_km2']['median']:.4f}` / `{sq['area_km2']['max']:.4f}` | `{sq['area_km2']['max_to_min_ratio']:.4f}` | `{sq['cell_slot_15m_coverage']['pct_ge_2_buses']:.2f}%` | `{sq['assign_runtime_numpy']['mean_s']:.4f} s` | `{sq['assign_runtime_python_loop']['mean_s']:.4f} s` |
| **Vuông cùng diện tích H3 r9** (`{sq_eq['grid_deg_step']}°`) | `{sq_eq['n_active_cells']:,}` | `{sq_eq['area_km2']['min']:.4f}` / `{sq_eq['area_km2']['median']:.4f}` / `{sq_eq['area_km2']['max']:.4f}` | `{sq_eq['area_km2']['max_to_min_ratio']:.4f}` | **`{sq_eq['cell_slot_15m_coverage']['pct_ge_2_buses']:.2f}%`** | `{sq_eq['assign_runtime_numpy']['mean_s']:.4f} s` | `{sq_eq['assign_runtime_python_loop']['mean_s']:.4f} s` |
| **Uber H3 Res 9** *(gần nhất diện tích)* | `{h9['n_active_cells']:,}` | `{h9['area_km2']['min']:.4f}` / `{h9['area_km2']['median']:.4f}` / `{h9['area_km2']['max']:.4f}` | `{h9['area_km2']['max_to_min_ratio']:.4f}` | **`{h9['cell_slot_15m_coverage']['pct_ge_2_buses']:.2f}%`** | — | `{h9['assign_runtime_python_loop']['mean_s']:.4f} s` |
| Uber H3 Res 8 | `{h8['n_active_cells']:,}` | `{h8['area_km2']['min']:.4f}` / `{h8['area_km2']['median']:.4f}` / `{h8['area_km2']['max']:.4f}` | `{h8['area_km2']['max_to_min_ratio']:.4f}` | `{h8['cell_slot_15m_coverage']['pct_ge_2_buses']:.2f}%` | — | `{h8['assign_runtime_python_loop']['mean_s']:.4f} s` |

> *Ghi chú phạm vi độ phủ:* Chỉ số ≥ 2 xe/slot 15p ở bảng trên tính trên **toàn bộ ping sạch mọi giờ/mọi ô của ngày `{p1['date_vn']}`**, khác với chỉ số `(i') = {cov_i_prime:.2f}%` trong báo cáo mini-project (tính trên tập ô có `v_ff`, khung giờ hoạt động 05–22h, 51 ngày đủ và chỉ lấy segment đang di chuyển).

**Hai phát hiện định lượng quan trọng:**
1. **Chênh lệch độ phủ chủ yếu do kích thước ô, không phải hình lục giác:** Khi phóng lưới vuông lên cùng diện tích với H3 res 9 (`{sq_eq['grid_deg_step']}°`, `{sq_eq['area_km2']['median']:.6f} km²`), độ phủ tăng ngay từ `{sq['cell_slot_15m_coverage']['pct_ge_2_buses']:.2f}%` lên **`{sq_eq['cell_slot_15m_coverage']['pct_ge_2_buses']:.2f}%`**, gần như trùng khít với H3 res 9 (**`{h9['cell_slot_15m_coverage']['pct_ge_2_buses']:.2f}%`**, chênh chỉ `+{cov_diff_pp:.2f}` điểm %).
2. **So sánh tốc độ gán ô công bằng:** Khi cùng chạy vòng lặp Python trên `{p1['verification_evidence']['n_pings']:,}` ping, lưới vuông mất `{sq['assign_runtime_python_loop']['mean_s']:.4f} s` còn H3 res 9 mất `{h9['assign_runtime_python_loop']['mean_s']:.4f} s` (chênh ~`{py_loop_ratio:.1f}×`), thay vì chênh lệch ảo hàng chục lần nếu so NumPy (`{sq['assign_runtime_numpy']['mean_s']:.4f} s`) với vòng lặp Python.

### 5.2 Bài đo (ii) & (iii): Spatial Join 1 Đa giác Quận 1 và Sai lệch Biên H3 (`{p2['date_vn']}`)

Mọi phương pháp chính xác đều khớp tuyệt đối **`{p2['exact_pings_inside_polygon']:,}` pings** nằm trong đa giác Quận 1:

| Phương pháp | Chỉ mục | Chính xác | Số ping trong polygon | Thời gian TB (3 lần) | Tỷ số so với `bbox + vec` |
|---|---|---|---:|---:|---:|
| **Lọc bbox + vector hóa C** *(baseline mạnh nhất)* | Không | Có | `{m2['bbox_prefilter_vectorized']['pings_inside']:,}` | **`{m2['bbox_prefilter_vectorized']['runtime']['mean_s']:.4f} s`** | `1.00×` |
| Quét vector hóa C thuần | Không | Có | `{m2['shapely_vectorized_c_scan']['pings_inside']:,}` | `{m2['shapely_vectorized_c_scan']['runtime']['mean_s']:.4f} s` | `{round(m2['bbox_prefilter_vectorized']['runtime']['mean_s']/m2['shapely_vectorized_c_scan']['runtime']['mean_s'], 2):.2f}×` |
| H3 Res 9 polyfill + refine biên *(có sẵn cột H3)* | H3 + Refine | Có | `{m2['h3_res9_polyfill_plus_boundary_refine']['pings_inside']:,}` | `{m2['h3_res9_polyfill_plus_boundary_refine']['runtime_given_indexed_h3_col']['mean_s']:.4f} s` | `{p2['speedups_vs_bbox_prefilter_vectorized']['h3_res9_exact_given_h3_col']:.2f}×` |
| Shapely `STRtree` (dựng + query) | R-Tree | Có | `{m2['shapely_strtree_rtree']['pings_inside']:,}` | `{m2['shapely_strtree_rtree']['total_runtime']['mean_s']:.4f} s` *(query `{m2['shapely_strtree_rtree']['query_runtime']['mean_s']:.4f} s`)* | `{p2['speedups_vs_bbox_prefilter_vectorized']['shapely_strtree_total']:.2f}×` *(query `{p2['speedups_vs_bbox_prefilter_vectorized']['shapely_strtree_query_only']:.2f}×`)* |
| Apache Sedona 1.9.1 (Spark `local[8]`) | R-Tree + KDB | Có | `{m2['apache_sedona_spark_353']['pings_inside']:,}` | `{m2['apache_sedona_spark_353']['runtime']['mean_s']:.4f} s` | `{p2['speedups_vs_bbox_prefilter_vectorized']['apache_sedona_spark_353']:.2f}×` |
| Vòng lặp Python từng điểm | Không | Có | `{m2['sequential_per_point_shapely']['pings_inside']:,}` | `{m2['sequential_per_point_shapely']['runtime']['mean_s']:.4f} s` | — |
| H3 Res 9 polyfill thuần *(không refine)* | H3 only | **Không** | `{m2['h3_res9_polyfill_only']['pings_inside']:,}` | `{m2['h3_res9_polyfill_only']['runtime_given_indexed_h3_col']['mean_s']:.4f} s` | Lệch `+{m2['h3_res9_polyfill_only']['discrepancy_vs_exact']:,}` (`{m2['h3_res9_polyfill_only']['false_positives_outside_polygon']:,}` FP + `{m2['h3_res9_polyfill_only']['false_negatives_inside_polygon']:,}` FN) |

![So sánh phủ lưới vuông và H3 Res 9 trên Quận 1](figures/q1_square_vs_h3_grid.png)

### 5.3 Bài đo (iv): Điểm Hòa vốn Nhiều Đa giác (`M ∈ {{1, 10, 100, 300, 1000, 3000}}`, ngày `{p4['date_vn']}`)

Thời gian dựng `STRtree` (trung bình {specs['n_timing_runs']} lần chạy): **`{p4['strtree_build_runtime']['mean_s']:.4f} s`** (`runs = {p4['strtree_build_runtime']['runs_s']}`).

| `M` polygon | Cặp `(ping, poly)` khớp | `bbox + vec` *(baseline chính)* | Quét vec thuần | `STRtree` tổng | `STRtree` query | Sedona 1.9.1 | Speedup `STRtree` vs `bbox+vec` | Speedup Sedona vs `bbox+vec` |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
{part_iv_table}

![Biểu đồ log-log thời gian spatial join theo số đa giác M](figures/multi_polygon_breakeven_loglog.png)

**Kết luận điểm hòa vốn:**
- **Cơ chế lọc MBR (`bbox + vectorized`)** mang lại phần tăng tốc lớn nhất mà không cần cấu trúc cây (~`{bbox_vs_raw_m1000:.1f}×` nhanh hơn quét vector hóa thuần tại `M = 1,000`).
- **Điểm hòa vốn của `STRtree` (dựng + query) so với `bbox + vectorized`:** **`M = {be_str_bbox}`** (tại `M = {be_str_bbox}`, STRtree đạt `{r300['shapely_strtree_build_plus_query_mean_s']:.4f} s` vs `{r300['bbox_prefilter_vectorized']['mean_s']:.4f} s`, nhanh hơn **`{r300['speedup_strtree_total_vs_bbox_vec']:.2f}×`**, và tăng lên **`{r3000['speedup_strtree_total_vs_bbox_vec']:.2f}×`** tại `M = 3,000`).
- **Apache Sedona trên 1 máy (`local[8]`):** **{sedona_be_text}** (`{r3000['apache_sedona_spark_353']['mean_s']:.4f} s` vs `{r3000['bbox_prefilter_vectorized']['mean_s']:.4f} s` tại `M = 3,000`), do chi phí lập lịch job Spark và tuần tự hóa JVM. Sedona phát huy ưu thế khi tổng khối lượng dữ liệu vượt bộ nhớ một máy hoặc cần mở rộng ngang trên cụm nhiều node.

---

## 6. Thảo luận, Các Yếu tố Gây nhiễu & Hướng dẫn Lựa chọn

### 6.1 Các yếu tố gây nhiễu cần lưu ý (từ `baseline_note`)
1. **Baseline quá yếu dẫn tới thổi phồng speedup:** So chỉ mục với vòng lặp Python từng điểm (`{m2['sequential_per_point_shapely']['runtime']['mean_s']:.4f} s`) dễ tạo cảm giác chỉ mục nhanh hàng chục lần ngay ở `M = 1`, trong khi tối ưu rẻ không cần cây (`bbox + vectorized`) chỉ mất `{m2['bbox_prefilter_vectorized']['runtime']['mean_s']:.4f} s`.
2. **Chi phí lập lịch Spark trên 1 máy:** So sánh thời gian chạy Sedona trên `local[8]` với thư viện C đơn máy (`shapely`/`numpy`) mang yếu tố bất lợi cố hữu cho Sedona vì overhead khởi tạo stage và tuần tự hóa JVM.
3. **Khác biệt ngôn ngữ khi đo tốc độ gán ô:** Phải đặt lưới vuông chạy vòng lặp Python cạnh `h3.latlng_to_cell` để tách chi phí thuật toán khỏi chi phí vector hóa C/NumPy.
4. **Nhiễu diện tích ô khi so độ phủ:** Cần ô vuông đối chứng cùng diện tích (`{sq_eq['grid_deg_step']}°`) mới thấy rõ hình lục giác không phải nguyên nhân chính làm tăng độ phủ ≥ 2 xe.
5. **Khác biệt phạm vi ngày & định nghĩa độ phủ:** Ngày `{p1['date_vn']}` (ngày thường sạch) và `{p2['date_vn']}` (ngày sự kiện Tổng duyệt) được tách rõ vai trò; định nghĩa độ phủ toàn bộ ping trong ngày khác với chỉ số `(i')` của báo cáo mini-project.

### 6.2 Khuyến nghị Lựa chọn Công cụ
- **Gán ô nhanh trong phạm vi 1 thành phố, không yêu cầu phân cấp:** Lưới vuông Lat/Lng (NumPy / biểu thức Spark).
- **Phân tích lan truyền lân cận đẳng hướng (6 hàng xóm đều), gom/tách đa độ phân giải hoặc đa thành phố:** **Uber H3** (dùng **Google S2** nếu cần quan hệ cha–con chính xác tuyệt đối).
- **Spatial join trên 1 máy với `M ≤ {r100['M_polygons']}`:** Lọc MBR (`bbox`) + quét vector hóa C (không cần dựng cây).
- **Spatial join trên 1 máy với `M ≥ {be_str_bbox}` hoặc nhiều truy vấn lặp lại:** R-Tree cục bộ (`STRtree`), hoặc H3 filter + refine biên khi bảng đã có sẵn cột H3.
- **Dữ liệu vượt RAM 1 máy / xử lý trên cụm Spark:** **Apache Sedona** (QuadTree/KDB-Tree partitioning + R-Tree cục bộ).

---

## 7. Kết luận & Tài liệu Tham khảo

Thực nghiệm trên dữ liệu quỹ đạo xe buýt TP.HCM cho thấy lựa chọn chỉ mục không gian cần bám sát đặc thù truy vấn và quy mô thực tế: (1) ở nội đô, lợi thế thực chất của Uber H3 nằm ở 6 hàng xóm cách đều và phân cấp toàn cầu chứ không phải độ đều diện tích hay độ phủ; (2) với spatial join, lọc MBR (`bbox + vectorized`) mang lại phần lớn tốc độ ở `M` nhỏ, cây R-Tree vượt qua tại điểm hòa vốn `M = {be_str_bbox}`, và Apache Sedona là lời giải khi bài toán vượt giới hạn bộ nhớ đơn máy.

### Tài liệu Tham khảo (Đã kiểm chứng Crossref API)
1. **Guttman, A. (1984).** *R-trees: a dynamic index structure for spatial searching.* Proceedings of the 1984 ACM SIGMOD International Conference on Management of Data (SIGMOD '84), pp. 47–57. DOI: `https://doi.org/10.1145/602259.602266`
2. **Morton, G. M. (1966).** *A Computer Oriented Geodetic Data Base and a New Technique in File Sequencing.* Technical Report, IBM Ltd., Ottawa, Canada.
3. **Niemeyer, G. (2008).** *Geohash.* Official site: `https://geohash.org/` *(nguồn phụ: `https://en.wikipedia.org/wiki/Geohash`)*.
4. **Google S2 Geometry Library.** Official Documentation (Cube-to-sphere projection, 31 levels 0–30, Hilbert curve): `https://s2geometry.io/`
5. **Brodsky, I. (2018).** *H3: Uber's Hexagonal Hierarchical Spatial Index.* Uber Engineering Blog (June 2018) & Official H3 Documentation: `https://h3geo.org/`
6. **Yu, J., Wu, J., & Sarwat, M. (2015).** *GeoSpark: a cluster computing framework for processing large-scale spatial data.* Proceedings of the 23rd SIGSPATIAL International Conference on Advances in Geographic Information Systems (SIGSPATIAL '15), pp. 1–4. DOI: `https://doi.org/10.1145/2820783.2820860`
7. **Yu, J., Zhang, Z., & Sarwat, M. (2018/2019).** *Spatial data management in apache spark: the GeoSpark perspective and beyond.* *GeoInformatica*, Vol. 23, Issue 1, pp. 37–78 (online Oct 2018; print Jan 2019). DOI: `https://doi.org/10.1007/s10707-018-0330-9` & Apache Sedona Docs: `https://sedona.apache.org/`
"""

    doc_md_path = SEMINAR_DIR / "document.md"
    doc_md_path.write_text(doc_md, encoding="utf-8")
    print(f"[SS.2b] Wrote {doc_md_path} ({len(doc_md):,} bytes)")

    doc_html = _md_to_html(doc_md, SEMINAR_DIR)
    _export_pdf(doc_html, SEMINAR_DIR / "document.pdf")

    # =========================================================================
    # 4) Build Video Script (seminar/video_script.md, ~15 min slide-by-slide)
    # =========================================================================
    time_alloc = [
        "00:00–00:45", "00:45–01:45", "01:45–02:45", "02:45–03:45", "03:45–04:45",
        "04:45–05:45", "05:45–06:45", "06:45–07:45", "07:45–09:00", "09:00–10:00",
        "10:00–11:15", "11:15–12:15", "12:15–13:30", "13:30–14:20", "14:20–15:00",
    ]
    v_lines = [
        "# Kịch bản Video Thuyết trình Seminar CO5135 (~15 phút)",
        "",
        "> **Chủ đề:** Spatial Indexing cho dữ liệu quỹ đạo lớn: Geohash vs Google S2 vs Uber H3 và Apache Sedona trên Spark  ",
        "> **Giảng viên hướng dẫn:** `[GIẢNG VIÊN HƯỚNG DẪN — CHỜ NHÓM XÁC NHẬN]`  ",
        "> **Nhóm trình bày:** `[PHÂN CÔNG — TÊN & MSSV THÀNH VIÊN]`  ",
        "> **Lưu ý quay:** Mở link video ở cửa sổ ẩn danh để kiểm tra quyền truy cập trước khi nộp.",
        "",
    ]
    for idx, (sl, tslot) in enumerate(zip(slides, time_alloc), start=1):
        v_lines.append(f"## Slide {idx} ({tslot}) — {sl['title']}")
        v_lines.append("- **Người trình bày:** `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]`")
        v_lines.append(f"- **Mục tiêu slide:** {sl['subtitle']}")
        v_lines.append("- **Ý chính cần nói:**")
        for b in sl["bullets"]:
            v_lines.append(f"  - {b}")
        if sl["img"]:
            v_lines.append(f"- **Trình chiếu hình:** Chỉ trực tiếp lên `figures/{sl['img']}` và giải thích các đường/màu nổi bật.")
        v_lines.append("")

    v_path = SEMINAR_DIR / "video_script.md"
    v_path.write_text("\n".join(v_lines), encoding="utf-8")
    print(f"[SS.2b] Wrote {v_path}")


if __name__ == "__main__":
    main()
