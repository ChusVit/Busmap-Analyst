"""
Track S — SS.2c Data-Driven Seminar Builder (`seminar/build_seminar.py`).

Generates ALL seminar deliverables directly from:
  - `results/seminar/ss2a_spatial_benchmark.json`
  - `results/01_data_profile.json`
  - `results/03_coverage.json`
  - `config/project.yaml`

Outputs:
  - `seminar/figures/zorder_vs_hilbert_8x8.png`       (Slide 6 diagram)
  - `seminar/figures/square_vs_hex_neighbors.png`     (Slide 4 diagram)
  - `seminar/figures/sedona_filter_refine_arch.png`   (Slide 9 diagram)
  - `seminar/figures/multi_polygon_breakeven_loglog.png` (Slide 13 chart)
  - `seminar/slides.md` + `seminar/slides.pdf`        (15 slides, 16:9)
  - `seminar/document.md` + `seminar/document.pdf`    (~8-12 pages A4, zero LaTeX)
  - `seminar/video_script.md`                         (~15 min slide-by-slide script)

Includes an automated PDF raw-character gate (`pypdf`): fails build if any
`$`, `\\text`, `\\sqrt`, or backtick `` ` `` appears in either rendered PDF.

Usage:
    .venv/bin/python seminar/build_seminar.py
    .venv/bin/python seminar/build_seminar.py --export-pdfs-only
"""
from __future__ import annotations

import argparse
import base64
import html
import json
import math
import re
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch, RegularPolygon, Rectangle
import pypdf

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipelines.common.config import load_config
from scripts.build_final_report import _md_to_html

SEMINAR_DIR = REPO_ROOT / "seminar"
FIG_DIR = SEMINAR_DIR / "figures"
RESULTS_DIR = REPO_ROOT / "results"
CHROME_BIN = "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"

FORBIDDEN_PDF_PATTERNS = [
    (r"\$", "raw LaTeX '$'"),
    (r"\\text\b", "raw LaTeX '\\text'"),
    (r"\\sqrt\b", "raw LaTeX '\\sqrt'"),
    (r"`", "raw markdown backtick '`'"),
]


def _load(rel: str) -> Dict[str, Any]:
    return json.loads((RESULTS_DIR / rel).read_text(encoding="utf-8"))


def _img_b64(path: Path) -> str:
    return base64.b64encode(path.read_bytes()).decode("ascii")


def _inline_md_to_html(text: str) -> str:
    """Escape HTML and render inline `code` as monospace <code>...</code> and **bold** as <strong>."""
    esc = html.escape(text)
    esc = re.sub(r"`([^`]+)`", r"<code>\1</code>", esc)
    esc = re.sub(r"\*\*([^*]+)\*\*", r"<strong>\1</strong>", esc)
    return esc


# =============================================================================
# 1. Custom Matplotlib Diagrams (Zero External Images)
# =============================================================================
def _hilbert_d2xy(n: int, d: int) -> Tuple[int, int]:
    x = y = 0
    s = 1
    t = d
    while s < n:
        rx = 1 & (t // 2)
        ry = 1 & (t ^ rx)
        if ry == 0:
            if rx == 1:
                x = s - 1 - x
                y = s - 1 - y
            x, y = y, x
        x += s * rx
        y += s * ry
        t //= 4
        s *= 2
    return x, y


def _morton_d2xy(d: int) -> Tuple[int, int]:
    x = y = 0
    for bit in range(4):
        x |= ((d >> (2 * bit)) & 1) << bit
        y |= ((d >> (2 * bit + 1)) & 1) << bit
    return x, y


def build_zorder_vs_hilbert_fig(out_path: Path) -> None:
    n = 8
    z_pts = [_morton_d2xy(d) for d in range(n * n)]
    h_pts = [_hilbert_d2xy(n, d) for d in range(n * n)]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(10.5, 4.9), dpi=200)

    for ax, pts, title, is_z in [
        (ax1, z_pts, "Đường cong Z-Order / Morton (Geohash)\nNhiều bước nhảy dài cắt ngang biên (đỏ)", True),
        (ax2, h_pts, "Đường cong Hilbert (Google S2)\n100% bước đi liên tiếp khoảng cách = 1", False),
    ]:
        for i in range(n + 1):
            ax.plot([i - 0.5, i - 0.5], [-0.5, n - 0.5], color="#e2e8f0", lw=0.7, zorder=1)
            ax.plot([-0.5, n - 0.5], [i - 0.5, i - 0.5], color="#e2e8f0", lw=0.7, zorder=1)
        for k in range(len(pts) - 1):
            x0, y0 = pts[k]
            x1, y1 = pts[k + 1]
            dist = math.hypot(x1 - x0, y1 - y0)
            if is_z and dist > 1.5:
                ax.plot([x0, x1], [y0, y1], color="#dc2626", lw=1.7, ls="--", alpha=0.85, zorder=3)
            else:
                ax.plot([x0, x1], [y0, y1], color="#0f766e", lw=2.0, zorder=3)
        xs = [p[0] for p in pts]
        ys = [p[1] for p in pts]
        ax.scatter(xs, ys, c=range(len(pts)), cmap="viridis", s=26, zorder=4)
        ax.text(xs[0], ys[0] - 0.34, "0", ha="center", va="center", fontsize=8, fontweight="bold", color="#0f172a")
        ax.text(xs[-1], ys[-1] + 0.34, "63", ha="center", va="center", fontsize=8, fontweight="bold", color="#0f172a")
        ax.set_xlim(-0.7, n - 0.3)
        ax.set_ylim(-0.7, n - 0.3)
        ax.set_aspect("equal")
        ax.set_xticks([])
        ax.set_yticks([])
        ax.set_title(title, fontsize=10.5, fontweight="bold", color="#0f172a", pad=8)

    fig.suptitle("So sánh Thứ tự Duyệt Không gian 1D trên Lưới 8×8: Z-Order vs Hilbert", fontsize=12, fontweight="bold", color="#0f766e", y=0.98)
    plt.tight_layout(rect=[0, 0.02, 1, 0.93])
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_path, dpi=200)
    plt.close(fig)
    print(f"[SS.2c] Wrote {out_path}")


def build_square_vs_hex_neighbors_fig(out_path: Path) -> None:
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(10.5, 4.8), dpi=200)

    # Left: Square 8-neighbors (4 edge @ d, 4 diagonal @ sqrt(2)*d)
    for dx in (-1, 0, 1):
        for dy in (-1, 0, 1):
            if dx == 0 and dy == 0:
                fc, ec = "#0f766e", "#0f172a"
            elif dx == 0 or dy == 0:
                fc, ec = "#99f6e4", "#0f766e"
            else:
                fc, ec = "#fed7aa", "#ea580c"
            ax1.add_patch(Rectangle((dx - 0.5, dy - 0.5), 1.0, 1.0, facecolor=fc, edgecolor=ec, lw=1.6))
            if not (dx == 0 and dy == 0):
                col = "#0f766e" if (dx == 0 or dy == 0) else "#c2410c"
                lbl = "d" if (dx == 0 or dy == 0) else "√2·d"
                ax1.annotate("", xy=(dx, dy), xytext=(0, 0), arrowprops=dict(arrowstyle="->", color=col, lw=1.8))
                ax1.text(dx * 0.62, dy * 0.62 + (0.12 if dy == 0 else 0), lbl, ha="center", va="center",
                         fontsize=8.5, fontweight="bold", color=col,
                         bbox=dict(boxstyle="round,pad=0.15", facecolor="white", edgecolor="none", alpha=0.85))
    ax1.text(0, 0, "Ô tâm", ha="center", va="center", fontsize=9.5, fontweight="bold", color="white")
    ax1.set_xlim(-1.75, 1.75)
    ax1.set_ylim(-1.75, 1.75)
    ax1.set_aspect("equal")
    ax1.axis("off")
    ax1.set_title("Lưới vuông (8 hàng xóm)\n4 cạnh cách d · 4 góc chéo cách √2·d (~1.41d)", fontsize=10.5, fontweight="bold", color="#0f172a")

    # Right: Hexagon 6 equidistant neighbors
    r = 0.62
    d_hex = math.sqrt(3) * r
    ax2.add_patch(RegularPolygon((0, 0), numVertices=6, radius=r, orientation=0, facecolor="#0f766e", edgecolor="#0f172a", lw=1.6))
    for k in range(6):
        ang = math.radians(60 * k)
        cx, cy = d_hex * math.cos(ang), d_hex * math.sin(ang)
        ax2.add_patch(RegularPolygon((cx, cy), numVertices=6, radius=r, orientation=0, facecolor="#99f6e4", edgecolor="#0f766e", lw=1.6))
        ax2.annotate("", xy=(cx, cy), xytext=(0, 0), arrowprops=dict(arrowstyle="->", color="#0f766e", lw=1.8))
        ax2.text(cx * 0.58, cy * 0.58, "d", ha="center", va="center", fontsize=9, fontweight="bold", color="#0f766e",
                 bbox=dict(boxstyle="round,pad=0.15", facecolor="white", edgecolor="none", alpha=0.85))
    ax2.text(0, 0, "Ô tâm", ha="center", va="center", fontsize=9.5, fontweight="bold", color="white")
    ax2.set_xlim(-1.9, 1.9)
    ax2.set_ylim(-1.9, 1.9)
    ax2.set_aspect("equal")
    ax2.axis("off")
    ax2.set_title("Lưới lục giác Uber H3 (6 hàng xóm)\n6 ô kề cạnh có khoảng cách tâm bằng nhau = d", fontsize=10.5, fontweight="bold", color="#0f172a")

    fig.suptitle("Cấu trúc Hàng xóm k-Ring: Bất đối xứng Ô vuông vs Đẳng hướng Lục giác", fontsize=12, fontweight="bold", color="#0f766e", y=0.98)
    plt.tight_layout(rect=[0, 0.02, 1, 0.93])
    fig.savefig(out_path, dpi=200)
    plt.close(fig)
    print(f"[SS.2c] Wrote {out_path}")


def build_sedona_arch_fig(out_path: Path) -> None:
    fig, ax = plt.subplots(figsize=(10.5, 4.4), dpi=200)
    ax.set_xlim(0, 12)
    ax.set_ylim(0, 4.5)
    ax.axis("off")

    boxes = [
        (0.3, 1.35, 2.3, 1.85, "#e0f2fe", "#0284c7", "1. Spatial Partitioning",
         "Phân hoạch theo mật độ\n(QuadTree / KDB-Tree)\nGiảm lệch tải giữa\ncác Spark Executor"),
        (3.25, 1.35, 2.3, 1.85, "#ccfbf1", "#0f766e", "2. Local R-Tree Index",
         "Dựng R-Tree cục bộ\ntrên từng partition\nbao quanh MBR của\ncác đối tượng"),
        (6.2, 1.35, 2.3, 1.85, "#fef3c7", "#d97706", "3. Filter (Lọc MBR)",
         "Loại nhanh cặp không\ngiao hộp bao (bbox)\n→ Giảm mạnh tập\nứng viên kiểm tra"),
        (9.15, 1.35, 2.5, 1.85, "#fce7f3", "#be123c", "4. Refine (Chính xác)",
         "Chạy ST_Contains /\nST_Intersects trên\ntập ứng viên nhỏ\n→ Kết quả chính xác 100%"),
    ]
    for x, y, w, h, fc, ec, title, desc in boxes:
        ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.12", facecolor=fc, edgecolor=ec, lw=2.0))
        ax.text(x + w / 2, y + h - 0.32, title, ha="center", va="top", fontsize=9.8, fontweight="bold", color=ec)
        ax.text(x + w / 2, y + h / 2 - 0.22, desc, ha="center", va="center", fontsize=8.4, color="#0f172a", linespacing=1.35)

    for x_arr in (2.72, 5.67, 8.62):
        ax.annotate("", xy=(x_arr + 0.42, 2.27), xytext=(x_arr, 2.27),
                    arrowprops=dict(arrowstyle="-|>,head_width=0.35,head_length=0.4", color="#334155", lw=2.2))

    ax.text(6.0, 3.85, "Kiến trúc Filter-and-Refine cho Spatial Join Phân tán trong Apache Sedona",
            ha="center", va="center", fontsize=12, fontweight="bold", color="#0f766e")
    ax.text(6.0, 0.55, "Thiết kế cho quy mô dữ liệu vượt RAM 1 máy (Yu, Zhang & Sarwat, GeoInformatica 2018/2019; Guttman, SIGMOD 1984)",
            ha="center", va="center", fontsize=8.5, color="#475569", style="italic")

    plt.tight_layout()
    fig.savefig(out_path, dpi=200)
    plt.close(fig)
    print(f"[SS.2c] Wrote {out_path}")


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

    fig, ax = plt.subplots(figsize=(9.6, 5.0), dpi=200)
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
    print(f"[SS.2c] Wrote {out_path}")


# =============================================================================
# 2. PDF Export & Automated Raw-Character Gate
# =============================================================================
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
    print(f"[SS.2c] Exported {pdf_path} ({pdf_path.stat().st_size:,} bytes)")


def verify_pdf_no_raw_markup(pdf_path: Path) -> int:
    reader = pypdf.PdfReader(str(pdf_path))
    n_pages = len(reader.pages)
    violations: List[str] = []
    for idx, page in enumerate(reader.pages, start=1):
        txt = page.extract_text() or ""
        for pat, desc in FORBIDDEN_PDF_PATTERNS:
            m = re.search(pat, txt)
            if m:
                s = max(0, m.start() - 25)
                e = min(len(txt), m.end() + 25)
                snip = " ".join(txt[s:e].split())
                violations.append(f"{pdf_path.name} p.{idx}: {desc} -> '{snip}'")
    if violations:
        print(f"[GATE FAIL] Raw markup detected in {pdf_path.name}:")
        for v in violations:
            print(f"  ! {v}")
        sys.exit(1)
    print(f"[GATE PASS] {pdf_path.name}: {n_pages} pages, 0 raw LaTeX/backtick characters.")
    return n_pages


def _render_slides_md_to_pdf(slides_md_path: Path, pdf_path: Path, seminar_dir: Path = SEMINAR_DIR) -> None:
    """Render seminar/slides.md (supporting bullets, Markdown tables, and hero images) to 16:9 PDF."""
    md_text = slides_md_path.read_text(encoding="utf-8")
    blocks = [b.strip() for b in md_text.split("\n---\n") if b.strip()]
    slide_divs: List[str] = []

    for idx, block in enumerate(blocks, start=1):
        lines = [ln.rstrip() for ln in block.splitlines() if ln.strip()]
        if lines and lines[0].startswith("# "):
            lines = lines[1:]

        title = ""
        subtitle = ""
        bullets: List[str] = []
        table_lines: List[str] = []
        img_rel: Optional[str] = None
        hero_img = False
        source = ""

        for ln in lines:
            if ln.startswith("## "):
                title = ln[3:].strip()
            elif ln.startswith("*") and ln.endswith("*") and not subtitle:
                subtitle = ln.strip("*")
            elif ln.startswith("|"):
                table_lines.append(ln)
            elif ln.startswith("- "):
                bullets.append(ln[2:].strip())
            elif ln.startswith("!["):
                m = re.search(r"\]\(([^)]+)\)", ln)
                if m:
                    img_rel = m.group(1)
                if "HERO" in ln.upper():
                    hero_img = True
            elif ln.startswith("> Nguồn:"):
                source = ln.replace("> Nguồn:", "").strip()

        parts_html: List[str] = []

        # Render Markdown table if present
        if table_lines:
            rows = [
                [c.strip() for c in ln.strip("|").split("|")]
                for ln in table_lines
                if not re.match(r"^\|[\s:\-|]+\|$", ln)
            ]
            if rows:
                ths = "".join(f"<th>{_inline_md_to_html(c)}</th>" for c in rows[0])
                trs = []
                for r in rows[1:]:
                    tds = "".join(f"<td>{_inline_md_to_html(c)}</td>" for c in r)
                    trs.append(f"<tr>{tds}</tr>")
                parts_html.append(f'<table class="sl-table"><thead><tr>{ths}</tr></thead><tbody>{"".join(trs)}</tbody></table>')

        if img_rel and hero_img:
            img_path = (seminar_dir / img_rel).resolve()
            b64 = _img_b64(img_path)
            b_html = "".join(f"<li>{_inline_md_to_html(b)}</li>" for b in bullets)
            body = (
                f'<div class="hero-wrap">'
                f'<ul class="hero-bullets">{b_html}</ul>'
                f'<div class="hero-img-box"><img src="data:image/png;base64,{b64}" /></div>'
                f'</div>'
            )
        elif img_rel:
            img_path = (seminar_dir / img_rel).resolve()
            b64 = _img_b64(img_path)
            b_html = "".join(f"<li>{_inline_md_to_html(b)}</li>" for b in bullets)
            body = (
                f'<div class="two-col">'
                f'<ul class="bullets">{b_html}</ul>'
                f'<div class="img-box"><img src="data:image/png;base64,{b64}" /></div>'
                f'</div>'
            )
        elif table_lines:
            b_html = "".join(f"<li>{_inline_md_to_html(b)}</li>" for b in bullets)
            extra = f'<ul class="table-note">{b_html}</ul>' if bullets else ""
            body = f'<div class="table-wrap">{"".join(parts_html)}{extra}</div>'
        else:
            b_html = "".join(f"<li>{_inline_md_to_html(b)}</li>" for b in bullets)
            body = f'<ul class="bullets full">{b_html}</ul>'

        slide_divs.append(
            f'<section class="slide">'
            f'<div class="hdr"><div class="title">{_inline_md_to_html(title)}</div>'
            f'<div class="sub">{_inline_md_to_html(subtitle)}</div></div>'
            f'<div class="body">{body}</div>'
            f'<div class="ftr"><span>Nguồn: {_inline_md_to_html(source)}</span>'
            f'<span>CO5135 Track S Seminar · Slide {idx}/{len(blocks)}</span></div>'
            f'</section>'
        )

    slides_css = """
    @page { size: 1280px 720px; margin: 0; }
    * { box-sizing: border-box; }
    body { margin: 0; padding: 0; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; color: #0f172a; }
    code { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 0.9em; background: #f1f5f9; padding: 1px 5px; border-radius: 4px; color: #0f766e; }
    .slide { width: 1280px; height: 720px; padding: 30px 44px 22px 44px; display: flex; flex-direction: column; justify-content: space-between; page-break-after: always; background: #ffffff; }
    .hdr { border-bottom: 3px solid #0d9488; padding-bottom: 8px; }
    .title { font-size: 26px; font-weight: 800; color: #0f766e; }
    .sub { font-size: 15px; color: #475569; margin-top: 3px; }
    .body { flex: 1; display: flex; align-items: center; padding: 12px 0; overflow: hidden; }
    .two-col { display: flex; gap: 24px; width: 100%; align-items: center; }
    .bullets { flex: 0.88; font-size: 17.5px; line-height: 1.55; margin: 0; padding-left: 22px; }
    .bullets.full { font-size: 20px; line-height: 1.65; max-width: 1140px; }
    .bullets li { margin-bottom: 13px; }
    .img-box { flex: 1.25; text-align: center; }
    .img-box img { max-width: 100%; max-height: 495px; border: 1px solid #cbd5e1; border-radius: 8px; }
    .hero-wrap { display: flex; flex-direction: column; width: 100%; height: 100%; justify-content: space-between; gap: 8px; }
    .hero-bullets { font-size: 16.5px; line-height: 1.42; margin: 0; padding-left: 22px; }
    .hero-bullets li { margin-bottom: 4px; }
    .hero-img-box { flex: 1; display: flex; align-items: center; justify-content: center; overflow: hidden; }
    .hero-img-box img { max-width: 100%; max-height: 455px; border: 1px solid #cbd5e1; border-radius: 8px; }
    .table-wrap { width: 100%; display: flex; flex-direction: column; gap: 14px; }
    .sl-table { width: 100%; border-collapse: collapse; font-size: 15.5px; }
    .sl-table th, .sl-table td { border: 1px solid #cbd5e1; padding: 9px 11px; text-align: left; }
    .sl-table th { background: #0f766e; color: #ffffff; font-weight: 700; }
    .sl-table tr:nth-child(even) td { background: #f8fafc; }
    .table-note { font-size: 16.5px; line-height: 1.5; margin: 0; padding-left: 22px; color: #1e293b; }
    .table-note li { margin-bottom: 6px; }
    .ftr { border-top: 1px solid #cbd5e1; padding-top: 7px; font-size: 12px; color: #64748b; display: flex; justify-content: space-between; }
    """
    slides_html = f"<!doctype html><html lang='vi'><head><meta charset='utf-8'><style>{slides_css}</style></head><body>{''.join(slide_divs)}</body></html>"
    _export_pdf(slides_html, pdf_path)


def export_pdfs_and_check_gate(seminar_dir: Path = SEMINAR_DIR) -> None:
    slides_md = seminar_dir / "slides.md"
    doc_md = seminar_dir / "document.md"
    slides_pdf = seminar_dir / "slides.pdf"
    doc_pdf = seminar_dir / "document.pdf"

    _render_slides_md_to_pdf(slides_md, slides_pdf, seminar_dir=seminar_dir)
    doc_html = _md_to_html(doc_md.read_text(encoding="utf-8"), seminar_dir)
    _export_pdf(doc_html, doc_pdf)

    verify_pdf_no_raw_markup(slides_pdf)
    verify_pdf_no_raw_markup(doc_pdf)


# =============================================================================
# 3. Main Data-Driven Generation
# =============================================================================
def generate_all() -> None:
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
    r10 = row_by_m[10]
    r100 = row_by_m[100]
    r300 = row_by_m[300]
    r1000 = row_by_m[1000]
    r3000 = row_by_m[3000]

    # Build all 4 seminar figures
    fig_z_h = FIG_DIR / "zorder_vs_hilbert_8x8.png"
    fig_nbr = FIG_DIR / "square_vs_hex_neighbors.png"
    fig_sed = FIG_DIR / "sedona_filter_refine_arch.png"
    fig_be = FIG_DIR / "multi_polygon_breakeven_loglog.png"
    fig_q1 = FIG_DIR / "q1_square_vs_h3_grid.png"

    build_zorder_vs_hilbert_fig(fig_z_h)
    build_square_vs_hex_neighbors_fig(fig_nbr)
    build_sedona_arch_fig(fig_sed)
    build_breakeven_chart(bench, fig_be)

    sedona_be_text = (
        f"M = {be_sed_bbox}"
        if be_sed_bbox is not None
        else "không thắng ở bất kỳ mức M ≤ 3,000 nào trên 1 máy"
    )
    cov_diff_pp = round(h9["cell_slot_15m_coverage"]["pct_ge_2_buses"] - sq_eq["cell_slot_15m_coverage"]["pct_ge_2_buses"], 2)
    py_loop_ratio = round(h9["assign_runtime_python_loop"]["mean_s"] / sq["assign_runtime_python_loop"]["mean_s"], 2)
    bbox_vs_raw_m1000 = round(r1000["vectorized_c_scan_loop"]["mean_s"] / r1000["bbox_prefilter_vectorized"]["mean_s"], 2)
    str_q_m10_speedup = r10["speedup_strtree_query_vs_bbox_vec"]

    # =========================================================================
    # Build Concise 15 Slides (seminar/slides.md)
    # =========================================================================
    slides_spec: List[Dict[str, Any]] = [
        {
            "title": "Spatial Indexing cho Dữ liệu Quỹ đạo Lớn",
            "subtitle": "Geohash vs Google S2 vs Uber H3 và Apache Sedona trên Spark · CO5135 Big Data",
            "bullets": [
                "Giảng viên hướng dẫn: [GIẢNG VIÊN HƯỚNG DẪN — CHỜ NHÓM XÁC NHẬN]",
                "Nhóm thực hiện: [PHÂN CÔNG — TÊN & MSSV THÀNH VIÊN]",
                "Chủ đề độc lập với 10 bài giảng chính khóa (_Intro_, trang 16)",
                "Trọng tâm: đánh đổi hình học, lọc MBR và điểm hòa vốn chỉ mục trên dữ liệu GPS thật.",
            ],
            "table": None,
            "img": None,
            "hero": False,
            "source": "seminar/README.md (_Intro_ trang 16) · seminar/OUTLINE.md",
            "script_extra": [
                "Mở đầu giới thiệu đề tài seminar và câu hỏi trung tâm: khi có hàng trăm triệu ping GPS quỹ đạo, làm sao lập chỉ mục hiệu quả và khi nào chỉ mục thực sự vượt quét tuần tự.",
            ],
        },
        {
            "title": "Bài toán: Vì sao cần Chỉ mục Không gian cho 103 Triệu Ping?",
            "subtitle": "Bối cảnh dữ liệu quỹ đạo lớn từ Mini-project xe buýt TP.HCM",
            "bullets": [
                f"Dữ liệu thật: {ov['total_rows_raw']:,} ping thô ({ov['total_rows_dedup']:,} sau dedup), {ov['distinct_vehicles']} xe, {ov['full_days_vn_count']} ngày đủ.",
                "3 tác vụ không gian cốt lõi: gán điểm vào ô lưới, truy vấn hàng xóm k-ring, spatial join với M đa giác.",
                f"Thử nghiệm mở rộng từ M = 1 đa giác Quận 1 ({p2['polygon_vertices']} đỉnh) đến M = {max(row_by_m):,} buffer bán kính 300 m quanh M ping ngẫu nhiên.",
                "Quét tuần tự O(N × M) bùng nổ khi M tăng → cần lọc MBR và chỉ mục phù hợp.",
            ],
            "table": None,
            "img": None,
            "hero": False,
            "source": "results/01_data_profile.json · results/seminar/ss2a_spatial_benchmark.json",
            "script_extra": [
                "Nhấn mạnh chỉ dùng mini-project làm bối cảnh dữ liệu; seminar không lặp lại RQ1–RQ4 mà tập trung sâu vào cấu trúc dữ liệu không gian.",
            ],
        },
        {
            "title": "Phân biệt Phạm vi: Khác gì Bài 3 (LSH) & Bài 9 (k-NN Graph)?",
            "subtitle": "Ranh giới rõ ràng với 10 bài giảng chính khóa CO5135",
            "bullets": [
                "Bài 3 — LSH (slide3-lsh-2026.pdf p. 12–13, 38–62): băm xác suất cho không gian NHIỀU CHIỀU; chỉ nhắc Haversine/Manhattan như độ đo.",
                "Bài 9 — k-NN Graph (Graph_2024.pdf p. 34–40): xây đồ thị láng giềng xấp xỉ NN-Descent tổng quát.",
                "Seminar này — Spatial Indexing 2D / Cầu: phân hoạch TẤT ĐỊNH (Geohash, S2, H3) và cây R-Tree/QuadTree cho truy vấn vùng chính xác.",
                "Không gọi Geohash/S2/H3 là LSH; không dạy lại Spark/RDD cơ bản của Bài 2.",
            ],
            "table": None,
            "img": None,
            "hero": False,
            "source": "seminar/lecture_coverage.md · seminar/topic_overlap_check.md",
            "script_extra": [
                "Giải thích rõ cho hội đồng thấy 0 trang trùng lặp với 10 bài giảng đã học.",
            ],
        },
        {
            "title": "Lưới vuông Lat/Lng: Ưu điểm & Bất đối xứng Hàng xóm",
            "subtitle": "Đối chiếu lý thuyết với số đo thực tế tại TP.HCM",
            "bullets": [
                f"Gán ô O(1): `floor((lat - lat_min) / {sq['grid_deg_step']}°)` — không cần thư viện ngoài.",
                f"Ở quy mô TP.HCM, diện tích gần như không méo (`max/min = {sq['area_km2']['max_to_min_ratio']:.4f}`); biến dạng cos(lat) chỉ lớn khi trải nhiều vĩ độ.",
                "Hạn chế thực tế: 4 ô cạnh cách d, 4 ô góc chéo cách √2·d; không có phân cấp 64-bit toàn cầu.",
            ],
            "table": None,
            "img": fig_nbr.name,
            "hero": False,
            "source": "config/project.yaml · results/seminar/ss2a_spatial_benchmark.json",
            "script_extra": [
                "Chỉ vào hình bên phải: ô vuông có 2 khoảng cách tâm khác nhau (d và √2·d ≈ 1.41d), còn lục giác H3 có 6 hàng xóm cách đều d.",
            ],
        },
        {
            "title": "Geohash: Đường cong Z-Order (Morton) & Mã Base32",
            "subtitle": "Mã hóa 2D → 1D đơn giản cho B-Tree và NoSQL",
            "bullets": [
                "Chia đôi luân phiên kinh độ / vĩ độ → trộn bit (Z-order, Morton 1966) → mã Base32 (Niemeyer 2008).",
                "Ưu điểm: chuỗi 1D có tính tiền tố phân cấp, tận dụng trực tiếp B-Tree prefix scan.",
                "Hạn chế: đứt gãy tại biên (2 điểm sát nhau có tiền tố khác hẳn → phải kiểm thêm 8 ô kề).",
                "Ô chữ nhật bị méo tỷ lệ ngang/dọc theo cos(lat) khi mở rộng nhiều vĩ độ.",
            ],
            "table": None,
            "img": None,
            "hero": False,
            "source": "Niemeyer (2008, geohash.org) · Morton (1966)",
            "script_extra": [
                "Nêu ví dụ kinh điển: hai điểm nằm hai bên đường xích đạo hoặc kinh tuyến chia đôi tuy cách nhau vài mét nhưng mã Geohash khác ngay ký tự đầu.",
            ],
        },
        {
            "title": "Google S2: Khối Lập phương Cầu & Đường cong Hilbert",
            "subtitle": "Bảo toàn tính cục bộ và quan hệ cha–con chính xác toàn cầu",
            "bullets": [
                "Chiếu mặt cầu lên 6 mặt khối lập phương + chia tứ phân qua 31 mức (level 0–30, khóa 64-bit).",
                "Đường cong Hilbert loại bỏ các bước nhảy dài cắt ngang biên của Z-order (xem hình 8×8).",
                "Quan hệ cha–con chính xác tuyệt đối; hỗ trợ region covering bằng các khoảng `[min_id, max_id]`.",
            ],
            "table": None,
            "img": fig_z_h.name,
            "hero": False,
            "source": "Google S2 Geometry Documentation (s2geometry.io)",
            "script_extra": [
                "Chỉ trực tiếp lên hình 8×8: đường nét đứt màu đỏ ở Z-order là các bước nhảy dài làm mất tính cục bộ, trong khi Hilbert đi liền mạch từng bước bằng 1.",
            ],
        },
        {
            "title": "Uber H3: Lưới Lục giác Phân cấp trên Khối 20 Mặt",
            "subtitle": "Cấu trúc đẳng hướng tối ưu cho bài toán di chuyển đô thị",
            "bullets": [
                "Chiếu cầu lên khối nhị thập diện (icosahedron), lát lục giác (+12 ngũ giác), 16 mức (res 0–15, tỷ lệ diện tích 7:1).",
                "Ưu điểm thật: 6 hàng xóm cách tâm đều nhau, phân cấp mượt (res 9 ↔ res 8), chuẩn toàn cầu 64-bit.",
                f"Lưu ý số đo TP.HCM: `max/min = {h9['area_km2']['max_to_min_ratio']:.4f}` (tương đương lưới vuông `{sq['area_km2']['max_to_min_ratio']:.4f}` ở nội đô).",
                "Đánh đổi: quan hệ cha–con xấp xỉ (aperture 7) — biên ô con không lồng khít tuyệt đối trong ô cha.",
            ],
            "table": None,
            "img": None,
            "hero": False,
            "source": "Brodsky (2018, h3geo.org) · results/seminar/ss2a_spatial_benchmark.json",
            "script_extra": [
                "Nhấn mạnh sự trung thực: ở quy mô nội đô, H3 không hơn lưới vuông về độ đều diện tích; lợi thế thật của H3 là 6 hàng xóm đều và phân cấp toàn cầu.",
            ],
        },
        {
            "title": "Bảng So sánh & Đánh đổi: Lat/Lng vs Geohash vs S2 vs H3",
            "subtitle": "Đối chiếu 6 tiêu chí kiến trúc cốt lõi",
            "bullets": [],
            "table": [
                ["Tiêu chí", "Lưới vuông Lat/Lng", "Geohash", "Google S2", "Uber H3"],
                ["Hình dạng ô", "Chữ nhật (độ)", "Chữ nhật (độ)", "Tứ giác cầu", "Lục giác (+12 ngũ giác)"],
                ["Phép chiếu & đường cong", "Phẳng · 2 chỉ số", "Phẳng · Z-order", "Lập phương · Hilbert", "20 mặt · Trục lục giác"],
                ["Mức phân giải", "1 mức cố định", "Theo độ dài chuỗi", "31 mức (0–30)", "16 mức (0–15)"],
                ["Quan hệ cha–con", "Không tự nhiên", "Chính xác", "Chính xác", "Xấp xỉ (aperture 7)"],
                ["Hàng xóm kề", "4 cạnh d + 4 chéo √2·d", "4 cạnh + 4 chéo", "4 cạnh", "6 cạnh cách đều d"],
                ["Độ đều diện tích (đo tại TP.HCM)", f"max/min = {sq['area_km2']['max_to_min_ratio']:.4f}", "như lưới vuông (cùng phép chia lat/lng)", "chưa đo", f"max/min = {h9['area_km2']['max_to_min_ratio']:.4f} (đo tại TP.HCM)"],
            ],
            "img": None,
            "hero": False,
            "source": "Niemeyer (2008) · s2geometry.io · h3geo.org · results/seminar/ss2a_spatial_benchmark.json",
            "script_extra": [
                "Đi nhanh từng hàng trong bảng để tóm gọn đánh đổi giữa 4 hệ lưới trước khi sang xử lý hình học vector phân tán với Apache Sedona.",
            ],
        },
        {
            "title": "Apache Sedona (GeoSpark): Spatial Join Phân tán trên Spark",
            "subtitle": "Mở rộng hình học OGC, phân hoạch chống lệch & Filter-and-Refine",
            "bullets": [
                "Hỗ trợ hình học vector chuẩn OGC (`ST_Point`, `ST_GeomFromText`, `ST_Contains`, `ST_Intersects`) trên Spark.",
                "Spatial Partitioning (QuadTree / KDB-Tree) chống lệch dữ liệu giữa các executor.",
                "Filter-and-Refine: R-Tree cục bộ (Guttman 1984) lọc MBR trước khi kiểm hình học chính xác.",
                "Mục tiêu kiến trúc: xử lý dữ liệu không gian vượt RAM 1 máy (Yu et al. 2015, 2018/2019).",
            ],
            "table": None,
            "img": fig_sed.name,
            "hero": False,
            "source": "Guttman (1984) · Yu et al. (2015, 2018/2019) · sedona.apache.org",
            "script_extra": [
                "Đi theo 4 bước của sơ đồ bên phải: Spatial Partitioning → Local R-Tree → Filter MBR → Refine chính xác.",
            ],
        },
        {
            "title": "Thiết kế Thực nghiệm Công bằng trên Dữ liệu TP.HCM",
            "subtitle": f"Máy đo: {specs['cpu']} ({specs['logical_cores']} cores, {specs['ram_gb']} GB RAM) · TB {specs['n_timing_runs']} lần chạy",
            "bullets": [
                f"Bài đo (i) — Ngày thường chuẩn {p1['date_vn']} ({p1['verification_evidence']['n_pings']:,} pings, 0 outage): cô lập diện tích ô bằng lưới vuông `{sq_eq['grid_deg_step']}°` cùng diện tích H3 res 9.",
                f"Bài đo (ii) — Ngày sự kiện Tổng duyệt {p2['date_vn']} ({p2['n_pings']:,} pings, 0 outage): join 1 đa giác Quận 1 với baseline mạnh nhất `bbox + vectorized`.",
                f"Bài đo (iv) — Điểm hòa vốn nhiều đa giác (`M ∈ {{1, 10, 100, 300, 1000, 3000}}`, buffer 300 m, `seed={specs['random_seed']}`).",
                f"Phiên bản ghim: `h3=={specs['libraries']['h3']}`, `shapely=={specs['libraries']['shapely']}`, `apache-sedona=={specs['libraries']['apache_sedona_python']}`.",
            ],
            "table": None,
            "img": None,
            "hero": False,
            "source": "results/seminar/ss2a_spatial_benchmark.json (git_sha=" + bmeta["git_sha"] + ")",
            "script_extra": [
                "Nhấn mạnh 2 nguyên tắc công bằng: (1) đo gán ô cùng ngôn ngữ vòng lặp Python và cô lập diện tích ô; (2) đặt baseline mạnh nhất `bbox + vectorized` không cần cây.",
            ],
        },
        {
            "title": "Kết quả Demo (i): Lưới vuông vs H3 & Kiểm soát Diện tích",
            "subtitle": f"Ngày thường chuẩn {p1['date_vn']} ({p1['verification_evidence']['n_pings']:,} pings, 0 outage)",
            "bullets": [
                f"Cô lập biến diện tích: vuông cùng diện tích đạt {sq_eq['cell_slot_15m_coverage']['pct_ge_2_buses']:.2f}% vs H3 res 9 đạt {h9['cell_slot_15m_coverage']['pct_ge_2_buses']:.2f}% (chênh +{cov_diff_pp:.2f} điểm %) → độ phủ tăng chủ yếu do Ô TO HƠN.",
                f"Độ phủ ở đây tính trên mọi ping sạch ngày 01/04 (khác chỉ số (i') = {cov_i_prime:.2f}% của báo cáo mini-project).",
            ],
            "table": [
                ["Hệ lưới", "Số ô có dữ liệu", "Diện tích trung vị (km²)", "≥ 2 xe / slot 15p", "Gán ô (Py-loop / NumPy)"],
                [f"Vuông {sq['grid_deg_step']}°", f"{sq['n_active_cells']:,}", f"{sq['area_km2']['median']:.4f}", f"{sq['cell_slot_15m_coverage']['pct_ge_2_buses']:.2f}%", f"{sq['assign_runtime_python_loop']['mean_s']:.4f}s / {sq['assign_runtime_numpy']['mean_s']:.4f}s"],
                [f"Vuông cùng diện tích ({sq_eq['grid_deg_step']}°)", f"{sq_eq['n_active_cells']:,}", f"{sq_eq['area_km2']['median']:.4f}", f"{sq_eq['cell_slot_15m_coverage']['pct_ge_2_buses']:.2f}%", f"{sq_eq['assign_runtime_python_loop']['mean_s']:.4f}s / {sq_eq['assign_runtime_numpy']['mean_s']:.4f}s"],
                ["Uber H3 Res 9 (gần nhất)", f"{h9['n_active_cells']:,}", f"{h9['area_km2']['median']:.4f}", f"{h9['cell_slot_15m_coverage']['pct_ge_2_buses']:.2f}%", f"{h9['assign_runtime_python_loop']['mean_s']:.4f}s / —"],
                ["Uber H3 Res 8", f"{h8['n_active_cells']:,}", f"{h8['area_km2']['median']:.4f}", f"{h8['cell_slot_15m_coverage']['pct_ge_2_buses']:.2f}%", f"{h8['assign_runtime_python_loop']['mean_s']:.4f}s / —"],
            ],
            "img": None,
            "hero": False,
            "source": "results/seminar/ss2a_spatial_benchmark.json · results/03_coverage.json",
            "script_extra": [
                f"Đọc kỹ bảng 4 hàng: cùng vòng lặp Python, lưới vuông ({sq['assign_runtime_python_loop']['mean_s']:.4f}s) nhanh hơn H3 res 9 ({h9['assign_runtime_python_loop']['mean_s']:.4f}s) khoảng {py_loop_ratio:.1f}×; còn nếu dùng NumPy vector hóa thì chỉ {sq['assign_runtime_numpy']['mean_s']:.4f}s.",
            ],
        },
        {
            "title": "Phủ Lưới Vuông vs H3 Res 9 trên Đa giác Quận 1",
            "subtitle": f"Ngày sự kiện Tổng duyệt {p2['date_vn']} · Mọi cách chính xác khớp {p2['exact_pings_inside_polygon']:,} pings",
            "bullets": [
                f"Đa giác Q1: Vuông {p3['square_0025deg_q1_cells']['interior']} ô trong / {p3['square_0025deg_q1_cells']['boundary']} ô biên · H3 res 9 {p3['h3_res9_q1_cells']['interior']} ô trong / {p3['h3_res9_q1_cells']['boundary']} ô biên.",
                f"H3 polyfill thuần (bỏ refine biên) sai lệch {m2['h3_res9_polyfill_only']['total_misclassified_boundary_pings']:,} ping biên → bắt buộc phải có bước refine.",
            ],
            "table": None,
            "img": fig_q1.name,
            "hero": True,
            "source": "seminar/figures/q1_square_vs_h3_grid.png · results/seminar/ss2a_spatial_benchmark.json",
            "script_extra": [
                f"Chi tiết đọc trong lời nói: tại M = 1 đa giác Q1 ngày {p2['date_vn']} ({p2['n_pings']:,} pings), `bbox + vectorized` chỉ mất {m2['bbox_prefilter_vectorized']['runtime']['mean_s']:.4f}s (nhanh nhất). Mọi phương pháp chính xác cùng ra {p2['exact_pings_inside_polygon']:,} pings. Nếu chỉ dùng H3 res 9 polyfill thuần ({m2['h3_res9_polyfill_only']['n_polyfill_cells']} ô) mà bỏ bước refine trên 23 ô biên màu cam, kết quả trả về {m2['h3_res9_polyfill_only']['pings_inside']:,} pings: lệch +{m2['h3_res9_polyfill_only']['discrepancy_vs_exact']:,} gồm {m2['h3_res9_polyfill_only']['false_positives_outside_polygon']:,} dương tính giả ngoài đa giác và {m2['h3_res9_polyfill_only']['false_negatives_inside_polygon']:,} âm tính giả bên trong.",
            ],
        },
        {
            "title": "Điểm Hòa vốn Spatial Join theo Số Đa giác M",
            "subtitle": f"Ngày sự kiện {p4['date_vn']} · Khớp tuyệt đối 100% số cặp (ping, polygon) ở mọi M",
            "bullets": [
                f"Lọc MBR (`bbox + vec`) mang lại tăng tốc chính (~{bbox_vs_raw_m1000:.1f}× ở M = 1,000); `STRtree` tổng thắng từ M = {be_str_bbox} ({r300['speedup_strtree_total_vs_bbox_vec']:.2f}× → {r3000['speedup_strtree_total_vs_bbox_vec']:.2f}× ở M = 3,000).",
                f"Apache Sedona trên 1 máy (`local[8]`): {sedona_be_text} do chi phí lập lịch Spark/JVM.",
            ],
            "table": None,
            "img": fig_be.name,
            "hero": True,
            "source": "seminar/figures/multi_polygon_breakeven_loglog.png · results/seminar/ss2a_spatial_benchmark.json",
            "script_extra": [
                f"Đọc chi tiết từng mốc trên biểu đồ log-log: tại M=1 ({r10['M_polygons']} vs 1), M=10 ({r10['bbox_prefilter_vectorized']['mean_s']:.4f}s), M=100 ({r100['bbox_prefilter_vectorized']['mean_s']:.4f}s), `bbox + vectorized` vẫn nhanh hơn STRtree tổng (dựng cây TB {p4['strtree_build_runtime']['mean_s']:.4f}s). Từ điểm hòa vốn M={be_str_bbox} ({r300['exact_matched_pairs']:,} cặp), STRtree tổng ({r300['shapely_strtree_build_plus_query_mean_s']:.4f}s) vượt `bbox + vec` ({r300['bbox_prefilter_vectorized']['mean_s']:.4f}s), và đến M=3,000 ({r3000['exact_matched_pairs']:,} cặp) nhanh hơn {r3000['speedup_strtree_total_vs_bbox_vec']:.2f}× ({r3000['shapely_strtree_build_plus_query_mean_s']:.4f}s vs {r3000['bbox_prefilter_vectorized']['mean_s']:.4f}s). Riêng nếu cây đã dựng sẵn, phần query của STRtree thắng ngay từ M=10 ({r10['shapely_strtree_query_only']['mean_s']:.4f}s vs {r10['bbox_prefilter_vectorized']['mean_s']:.4f}s, {str_q_m10_speedup:.2f}×).",
            ],
        },
        {
            "title": "Hướng dẫn Lựa chọn Công cụ Dựa trên Điểm Hòa vốn",
            "subtitle": "Khuyến nghị thực tiễn bám sát kết quả đo",
            "bullets": [
                "Gán ô 1 thành phố, ưu tiên tốc độ → Lưới vuông Lat/Lng; cần 6 hàng xóm đều / phân cấp toàn cầu → Uber H3 (hoặc S2 nếu cần cha–con chính xác).",
                f"Spatial join 1 máy, M nhỏ (M ≤ {r100['M_polygons']}) → Lọc MBR (`bbox`) + quét vector hóa (rẻ, không cần cây).",
                f"Spatial join 1 máy, M ≥ {be_str_bbox} (hoặc cây dựng sẵn tái sử dụng: phần query thắng từ M = 10 với {str_q_m10_speedup:.2f}×) → R-Tree cục bộ (`STRtree`).",
                "Dữ liệu vượt RAM 1 máy / cần chạy cụm Spark phân tán → Apache Sedona (KDB-Tree partitioning + R-Tree cục bộ).",
            ],
            "table": None,
            "img": None,
            "hero": False,
            "source": "results/seminar/ss2a_spatial_benchmark.json · Yu et al. (2018/2019)",
            "script_extra": [
                "Lưu ý: không khuyến nghị H3 filter+refine cho M ≥ 300 vì bài đo chỉ kiểm nghiệm H3 ở M = 1.",
            ],
        },
        {
            "title": "Kết luận & Tài liệu Tham khảo",
            "subtitle": "3 thông điệp chính & nguồn xác thực Crossref",
            "bullets": [
                "1) Giá trị thật của H3 ở đô thị là 6 hàng xóm cách đều & phân cấp toàn cầu — không phải độ đều diện tích hay độ phủ.",
                f"2) Lọc MBR (`bbox + vec`) mang lại phần tăng tốc chính (~{bbox_vs_raw_m1000:.1f}×); R-Tree thắng từ M = {be_str_bbox}; Sedona dành cho quy mô vượt RAM.",
                "3) Đánh giá công bằng bắt buộc gồm baseline rẻ không cần cây và kiểm soát diện tích ô.",
                "Nguồn: Guttman (1984) · Morton (1966) · Niemeyer (2008, geohash.org) · S2 (s2geometry.io) · Brodsky (2018, h3geo.org) · Yu et al. (SIGSPATIAL 2015; GeoInformatica 2018/2019).",
            ],
            "table": None,
            "img": None,
            "hero": False,
            "source": "CO5135 Track S Seminar · Crossref-verified references",
            "script_extra": [
                "Cảm ơn giảng viên và hội đồng đã lắng nghe; mời đặt câu hỏi.",
            ],
        },
    ]

    # Write seminar/slides.md
    s_lines = ["# Seminar CO5135 — Spatial Indexing cho Dữ liệu Quỹ đạo Lớn (15 slides)", ""]
    for idx, sl in enumerate(slides_spec, start=1):
        s_lines.append(f"## Slide {idx}: {sl['title']}")
        s_lines.append(f"*{sl['subtitle']}*")
        s_lines.append("")
        if sl["table"]:
            hdr = sl["table"][0]
            s_lines.append("| " + " | ".join(hdr) + " |")
            s_lines.append("|" + "|".join(["---"] * len(hdr)) + "|")
            for row in sl["table"][1:]:
                s_lines.append("| " + " | ".join(row) + " |")
            s_lines.append("")
        for b in sl["bullets"]:
            s_lines.append(f"- {b}")
        if sl["img"]:
            alt = f"HERO: {sl['title']}" if sl["hero"] else sl["title"]
            s_lines.append(f"\n![{alt}](figures/{sl['img']})")
        s_lines.append(f"\n> Nguồn: {sl['source']}")
        s_lines.append("\n---\n")

    slides_md_path = SEMINAR_DIR / "slides.md"
    slides_md_path.write_text("\n".join(s_lines), encoding="utf-8")
    print(f"[SS.2c] Wrote {slides_md_path}")

    # =========================================================================
    # Build Clean Seminar Document (seminar/document.md — ZERO raw LaTeX!)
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
3. **Kết nối không gian điểm–đa giác (Point-in-Polygon Spatial Join):** lọc và đếm số điểm nằm trong M vùng quan tâm — từ M = 1 đa giác cấm đường trung tâm Quận 1 ({p2['polygon_vertices']} đỉnh) đến M = 1–{max(row_by_m):,} vùng buffer bán kính 300 m quanh M ping chọn ngẫu nhiên.

Tài liệu này khảo sát có hệ thống bốn cách tổ chức chỉ mục không gian phổ biến (**Lưới vuông Lat/Lng**, **Geohash**, **Google S2**, **Uber H3**) cùng bộ mở rộng xử lý không gian phân tán **Apache Sedona** trên Spark, sau đó thực hiện kiểm chứng định lượng công bằng trên dữ liệu quỹ đạo xe buýt TP.HCM để xác định rõ các yếu tố gây nhiễu và điểm hòa vốn thực tế M.

### 1.1 Phân biệt Phạm vi với 10 Bài giảng Chính khóa

Theo yêu cầu môn học (`_Intro_Big data_2026-2027-HK1 (IMP).pdf`, trang 16), chủ đề seminar phải **khác 10 bài giảng** và được phép lấy từ mini-project. Kết quả rà soát toàn bộ 15 file PDF bài giảng (`seminar/lecture_coverage.md`, `seminar/topic_overlap_check.md`) xác nhận chủ đề này có **0 trang trùng lặp**:

| Khía cạnh | Bài 3 — LSH (`slide3-lsh-2026.pdf` p. 12–13, 38–62) | Bài 9 — k-NN Graph (`Graph_2024.pdf` p. 34–40) | Seminar này — Spatial Indexing 2D / Cầu |
|---|---|---|---|
| Không gian dữ liệu | Vector đặc trưng nhiều chiều (văn bản, ảnh) | Không gian khoảng cách tổng quát | Tọa độ địa lý 2D / bề mặt cầu WGS84 |
| Bản chất thuật toán | Băm xác suất ngẫu nhiên (Min-Hash, Random Hyperplanes) | Heuristic lặp NN-Descent (*"bạn của bạn"*) | Phân hoạch **tất định** (DGGS) hoặc cây bao hình học (R-Tree/QuadTree) |
| Mục tiêu truy vấn | Tìm cặp tương đồng xấp xỉ | Xây đồ thị k láng giềng xấp xỉ | Gom ô lưới, k-ring địa lý, truy vấn vùng / spatial join chính xác |
| Ranh giới thuật ngữ | Chỉ nhắc Haversine/Manhattan như độ đo | Không dùng cấu trúc chỉ mục địa lý | **Không gọi Geohash/S2/H3 là LSH**; không lặp lại Spark/RDD cơ bản của Bài 2 |

---

## 2. Các Hệ Lưới & Chỉ mục Không gian: Lat/Lng Grid, Geohash, Google S2 và Uber H3

### 2.1 Lưới vuông Lat/Lng (Baseline)
Lưới vuông chia trực tiếp mặt phẳng kinh độ–vĩ độ WGS84 bằng phép toán số học O(1): `i_lat = floor((lat - lat_min) / step)`, `i_lng = floor((lng - lng_min) / step)`. Với `step = {sq['grid_deg_step']}°` (≈ 275 m tại TP.HCM), lưới vuông cực nhanh và không cần thư viện ngoài. Tuy nhiên, cần phân biệt rõ hai khía cạnh hình học:
- **Ở quy mô một thành phố (TP.HCM):** tỷ số diện tích lớn nhất / nhỏ nhất đo được của lưới vuông chỉ là **{sq['area_km2']['max_to_min_ratio']:.4f}** (từ `{sq['area_km2']['min']:.6f}` đến `{sq['area_km2']['max']:.6f}` km²), tức hầu như không méo diện tích. Biến dạng theo cos(lat) chỉ trở nên nghiêm trọng khi dữ liệu trải rộng qua nhiều dải vĩ độ (quy mô quốc gia hoặc toàn cầu).
- **Hạn chế thực sự ngay ở quy mô đô thị:** (a) **hai khoảng cách hàng xóm khác nhau** — 4 ô kề cạnh cách tâm d, trong khi 4 ô góc chéo cách tâm √2·d (tạo bất đối xứng trong các mô hình lan truyền 8 hàng xóm); (b) **không có hệ mã phân cấp 64-bit chuẩn toàn cầu** (mỗi thành phố phải tự định nghĩa `lat_min/lng_min`).

![Cấu trúc hàng xóm ô vuông vs lục giác](figures/square_vs_hex_neighbors.png)

### 2.2 Geohash (Z-Order / Morton Curve + Base32)
Được Gustavo Niemeyer giới thiệu năm 2008 (`geohash.org`) dựa trên đường cong **Z-order (Morton, 1966)**, Geohash chia đôi luân phiên khoảng kinh độ [-180, 180] và vĩ độ [-90, 90], trộn các bit kinh độ (vị trí chẵn) và vĩ độ (vị trí lẻ) rồi mã hóa theo nhóm 5 bit bằng bảng chữ cái **Base32**.
- **Ưu điểm:** biểu diễn 2D thành chuỗi 1D có tính tiền tố phân cấp (cắt bớt ký tự cuối để tăng kích thước ô), tương thích trực tiếp với B-Tree trong RDBMS hoặc khóa hàng trong NoSQL.
- **Hạn chế:** (1) **đứt gãy tại biên (edge discontinuity)** — hai điểm rất gần nhau nằm hai bên đường kinh tuyến/vĩ tuyến chia đôi có tiền tố hoàn toàn khác nhau, buộc truy vấn lân cận phải mở rộng 8 ô xung quanh; (2) hình chữ nhật biến dạng theo vĩ độ trên phạm vi rộng.

### 2.3 Google S2 Geometry (Cube-to-Sphere + Đường cong Hilbert)
Thư viện mã nguồn mở **Google S2** (`s2geometry.io`) giải quyết biến dạng chiếu phẳng bằng cách chiếu bề mặt hình cầu lên **6 mặt khối lập phương** kèm phép biến đổi phi tuyến giúp diện tích các ô đồng đều hơn trên toàn cầu. Mỗi mặt lập phương được chia tứ phân (quadtree) qua **31 mức độ phân giải (level 0 đến level 30)** — từ toàn bộ một mặt khối lập phương (~85 triệu km²) xuống cỡ ~1 cm².

Thứ tự duyệt các ô trên mỗi mặt sử dụng **đường cong Hilbert**, vốn bảo toàn tính cục bộ không gian tốt hơn Z-order (tránh các bước nhảy dài cắt ngang vùng). Mỗi ô được mã hóa thành một số nguyên 64-bit `S2CellId`. Điểm mạnh nhất của S2 là **quan hệ cha–con chính xác tuyệt đối** và thuật toán **Region Covering** biểu diễn vùng bất kỳ bằng tập hợp nhỏ các khoảng 1D `[min_id, max_id]`, tối ưu cho lưu trữ phân tán theo dải khóa.

![So sánh đường cong Z-order và Hilbert trên lưới 8x8](figures/zorder_vs_hilbert_8x8.png)

### 2.4 Uber H3 (Icosahedron + Lục giác Phân cấp)
**Uber H3** (Brodsky, 2018; `h3geo.org`) chiếu mặt cầu lên **khối nhị thập diện (20 mặt tam giác)** và lát gạch bằng **lục giác đều** (kèm đúng 12 ngũ giác tại các đỉnh ở mỗi độ phân giải) qua **16 mức độ phân giải (`res 0` đến `res 15`)**, tỷ lệ diện tích giữa hai mức liên tiếp xấp xỉ 7:1, định danh bằng số nguyên 64-bit.
- **Ưu điểm nổi bật cho dữ liệu giao thông đô thị:** (1) **đúng 6 hàng xóm kề cạnh có khoảng cách tâm bằng nhau** (loại bỏ hoàn toàn bất đối xứng cạnh/chéo √2·d của lưới vuông), (2) **phân cấp đa mức** cho phép gom/tách linh hoạt (ví dụ `res 9 ↔ res 8`), (3) **nhất quán toàn cầu** không phụ thuộc gốc tọa độ địa phương.
- **Đánh đổi:** lưới lục giác có hệ số chia **aperture 7** nên quan hệ cha–con là **xấp xỉ** (biên của 7 ô con hơi thò ra/thụt vào so với biên ô cha, khác với tính bao hàm tuyệt đối của S2 và Geohash).

### 2.5 Bảng So sánh Tổng hợp

| Tiêu chí | Lưới vuông Lat/Lng | Geohash | Google S2 | Uber H3 |
|---|---|---|---|---|
| Hình dạng ô | Hình chữ nhật (độ) | Hình chữ nhật (độ) | Tứ giác cầu | Lục giác (+12 ngũ giác) |
| Phép chiếu | Phẳng WGS84 | Phẳng WGS84 | Khối lập phương 6 mặt | Khối 20 mặt (Icosahedron) |
| Đường cong điền đầy | Không (2 chỉ số) | Z-order (Morton) | Hilbert curve | Hệ trục lục giác phân cấp |
| Số mức phân giải | 1 mức cố định | Theo độ dài chuỗi | **31 mức (level 0–30)** | **16 mức (res 0–15)** |
| Quan hệ cha–con | Không tự nhiên | Chính xác | Chính xác | Xấp xỉ (aperture 7) |
| Hàng xóm kề | 4 cạnh (d) / 8 cả chéo (√2·d) | 4 cạnh / 8 cả chéo | 4 cạnh | **6 cạnh cách đều** |
| Độ đều diện tích (đo tại TP.HCM) | max/min = {sq['area_km2']['max_to_min_ratio']:.4f} | như lưới vuông (cùng phép chia lat/lng) | chưa đo | max/min = {h9['area_km2']['max_to_min_ratio']:.4f} (đo tại TP.HCM) |

---

## 3. Xử lý Không gian Phân tán trên Spark: Apache Sedona (GeoSpark)

Các hệ lưới rời rạc DGGS (Geohash, S2, H3) rất mạnh cho gom nhóm điểm và truy vấn k-ring, nhưng không thể tự mình thực hiện phép kiểm tra hình học chính xác (`ST_Contains`, `ST_Intersects`) với đa giác tùy ý mà không phát sinh sai số ở các ô cắt biên. Để giải quyết bài toán hình học vector ở quy mô dữ liệu vượt bộ nhớ một máy, **Apache Sedona** (tiền thân là **GeoSpark**, Yu, Wu & Sarwat, 2015; Yu, Zhang & Sarwat, 2018/2019; `sedona.apache.org`) mở rộng trực tiếp Apache Spark theo ba lớp kỹ thuật chuyên biệt (không lặp lại cơ chế RDD/DataFrame cơ bản của Bài 2):

1. **SpatialRDD / Spatial DataFrame & Chuẩn OGC:** cung cấp kiểu hình học gốc (`Point`, `Polygon`, `LineString`) cùng các hàm SQL không gian chuẩn OGC (`ST_Point`, `ST_GeomFromText`, `ST_Contains`, `ST_Intersects`) với bộ tuần tự hóa tối ưu bộ nhớ.
2. **Spatial Partitioning chống lệch dữ liệu (Data Skew):** thay vì phân hoạch ngẫu nhiên theo hash (khiến các điểm cùng vùng địa lý nằm rải rác trên nhiều node), Sedona lấy mẫu phân bố không gian và chia lưới phân hoạch theo mật độ bằng **QuadTree** hoặc **KDB-Tree**, đảm bảo các đối tượng gần nhau về mặt địa lý rơi vào cùng partition và cân bằng tải giữa các executor.
3. **Local Spatial Indexing & Filter-and-Refine:** bên trong từng partition, Sedona dựng chỉ mục cục bộ **R-Tree** (Guttman, 1984) hoặc **QuadTree** bao quanh các hộp giới hạn tối thiểu (**MBR — Minimum Bounding Rectangle**). Khi thực hiện **Distributed Spatial Join** (`pings × polygons`), bước *Filter* dùng R-Tree loại nhanh hầu hết cặp không giao MBR, sau đó bước *Refine* mới chạy phép kiểm hình học chính xác trên tập ứng viên nhỏ.

![Kiến trúc Filter-and-Refine của Apache Sedona](figures/sedona_filter_refine_arch.png)

---

## 4. Thiết kế Thực nghiệm Công bằng trên Dữ liệu Xe buýt TP.HCM

Toàn bộ thực nghiệm được viết độc lập tại `seminar/demo/run_spatial_demo.py` (không chỉnh sửa pipeline của mini-project), chạy trên máy **{specs['cpu']}** ({specs['logical_cores']} nhân logic, **{specs['ram_gb']} GB RAM**, {specs['os']}, Python {specs['python']}, `h3=={specs['libraries']['h3']}`, `shapely=={specs['libraries']['shapely']}`, `pyspark=={specs['libraries']['pyspark']}`, `apache-sedona=={specs['libraries']['apache_sedona_python']}`, JAR `{specs['libraries']['apache_sedona_jar']}`). Mọi thời gian đều là **trung bình của {specs['n_timing_runs']} lần chạy** (kể cả thời gian dựng cây `STRtree`).

- **Bài đo (i) — Ngày thường chuẩn {p1['date_vn']}:** Đã kiểm chứng từ `config/project.yaml` và `results/01_outage_slots.csv`: không lễ, không sự kiện, ngoài chế độ phân luồng 18–30/04, **{p1['verification_evidence']['outage_slots']} slot outage**, tổng **{p1['verification_evidence']['n_pings']:,} pings**. So sánh 4 cấu hình: lưới vuông {sq['grid_deg_step']}°, **lưới vuông đối chứng cùng diện tích với H3 res 9 ({sq_eq['grid_deg_step']}°)**, H3 res 8 và H3 res 9. Lưới vuông được đo gán ô theo **cả NumPy lẫn vòng lặp Python** để so cùng điều kiện với `h3.latlng_to_cell`.
- **Bài đo (ii) — Spatial Join 1 đa giác (Quận 1) trên ngày sự kiện {p2['date_vn']}:** Ghi rõ {p2['date_vn']} là **ngày sự kiện Tổng duyệt** (cấm xe 03:00–13:00 ICT, {p2['outage_slots']} slot outage, **{p2['n_pings']:,} pings**). Đặt **`bbox_prefilter_vectorized`** (lọc MBR bằng NumPy rồi `shapely.contains_xy`, không cần cây) làm baseline mạnh nhất, so với quét vector hóa thuần, vòng lặp Python, `STRtree`, H3 res 9 (polyfill thuần và polyfill + refine biên), và Apache Sedona 1.9.1.
- **Bài đo (iv) — Điểm hòa vốn nhiều đa giác (M ∈ {{1, 10, 100, 300, 1000, 3000}}) trên ngày {p4['date_vn']}:** Sinh M vùng buffer bán kính 300 m (16 đỉnh xấp xỉ WGS84 theo cos(lat)) quanh M ping chọn ngẫu nhiên (`seed = {specs['random_seed']}`). So sánh `bbox_prefilter_vectorized`, quét vector hóa thuần (chạy tới M = 1,000; bỏ qua M = 3,000 vì tốn khoảng 55 s × 3 lần và bị `bbox + vectorized` áp đảo), `STRtree` (dựng 1 lần trung bình 3 lần chạy + query M), và Apache Sedona 1.9.1. Mọi phương pháp chạy đều được `assert` khớp tuyệt đối số cặp (ping, polygon).

---

## 5. Kết quả Thực nghiệm

### 5.1 Bài đo (i): Lưới vuông vs H3 & Cô lập Yếu tố Diện tích ({p1['date_vn']})

| Hệ lưới | Số ô có dữ liệu | Diện tích min / median / max (km²) | Tỷ số max/min | Độ phủ ≥ 2 xe/slot 15p* | Gán ô (NumPy) | Gán ô (Vòng lặp Python) |
|---|---:|---|---:|---:|---:|---:|
| Lưới vuông {sq['grid_deg_step']}° | {sq['n_active_cells']:,} | {sq['area_km2']['min']:.4f} / {sq['area_km2']['median']:.4f} / {sq['area_km2']['max']:.4f} | {sq['area_km2']['max_to_min_ratio']:.4f} | {sq['cell_slot_15m_coverage']['pct_ge_2_buses']:.2f}% | {sq['assign_runtime_numpy']['mean_s']:.4f} s | {sq['assign_runtime_python_loop']['mean_s']:.4f} s |
| **Vuông cùng diện tích H3 r9** ({sq_eq['grid_deg_step']}°) | {sq_eq['n_active_cells']:,} | {sq_eq['area_km2']['min']:.4f} / {sq_eq['area_km2']['median']:.4f} / {sq_eq['area_km2']['max']:.4f} | {sq_eq['area_km2']['max_to_min_ratio']:.4f} | **{sq_eq['cell_slot_15m_coverage']['pct_ge_2_buses']:.2f}%** | {sq_eq['assign_runtime_numpy']['mean_s']:.4f} s | {sq_eq['assign_runtime_python_loop']['mean_s']:.4f} s |
| **Uber H3 Res 9** *(gần nhất diện tích)* | {h9['n_active_cells']:,} | {h9['area_km2']['min']:.4f} / {h9['area_km2']['median']:.4f} / {h9['area_km2']['max']:.4f} | {h9['area_km2']['max_to_min_ratio']:.4f} | **{h9['cell_slot_15m_coverage']['pct_ge_2_buses']:.2f}%** | — | {h9['assign_runtime_python_loop']['mean_s']:.4f} s |
| Uber H3 Res 8 | {h8['n_active_cells']:,} | {h8['area_km2']['min']:.4f} / {h8['area_km2']['median']:.4f} / {h8['area_km2']['max']:.4f} | {h8['area_km2']['max_to_min_ratio']:.4f} | {h8['cell_slot_15m_coverage']['pct_ge_2_buses']:.2f}% | — | {h8['assign_runtime_python_loop']['mean_s']:.4f} s |

> *Ghi chú phạm vi độ phủ:* Chỉ số ≥ 2 xe/slot 15p ở bảng trên tính trên **toàn bộ ping sạch mọi giờ/mọi ô của ngày {p1['date_vn']}**, khác với chỉ số (i') = {cov_i_prime:.2f}% trong báo cáo mini-project (tính trên tập ô có v_ff, khung giờ hoạt động 05–22h, 51 ngày đủ và chỉ lấy segment đang di chuyển).

**Hai phát hiện định lượng quan trọng:**
1. **Chênh lệch độ phủ chủ yếu do kích thước ô, không phải hình lục giác:** Khi phóng lưới vuông lên cùng diện tích với H3 res 9 ({sq_eq['grid_deg_step']}°, {sq_eq['area_km2']['median']:.6f} km²), độ phủ tăng ngay từ {sq['cell_slot_15m_coverage']['pct_ge_2_buses']:.2f}% lên **{sq_eq['cell_slot_15m_coverage']['pct_ge_2_buses']:.2f}%**, gần như trùng khít với H3 res 9 (**{h9['cell_slot_15m_coverage']['pct_ge_2_buses']:.2f}%**, chênh chỉ +{cov_diff_pp:.2f} điểm %).
2. **So sánh tốc độ gán ô công bằng:** Khi cùng chạy vòng lặp Python trên {p1['verification_evidence']['n_pings']:,} ping, lưới vuông mất {sq['assign_runtime_python_loop']['mean_s']:.4f} s còn H3 res 9 mất {h9['assign_runtime_python_loop']['mean_s']:.4f} s (chênh ~{py_loop_ratio:.1f}×), thay vì chênh lệch ảo hàng chục lần nếu so NumPy ({sq['assign_runtime_numpy']['mean_s']:.4f} s) với vòng lặp Python.

### 5.2 Bài đo (ii) & (iii): Spatial Join 1 Đa giác Quận 1 và Sai lệch Biên H3 ({p2['date_vn']})

Mọi phương pháp chính xác đều khớp tuyệt đối **{p2['exact_pings_inside_polygon']:,} pings** nằm trong đa giác Quận 1:

| Phương pháp | Chỉ mục | Chính xác | Số ping trong polygon | Thời gian TB (3 lần) | Tỷ số so với bbox + vec |
|---|---|---|---:|---:|---:|
| **Lọc bbox + vector hóa C** *(baseline mạnh nhất)* | Không | Có | {m2['bbox_prefilter_vectorized']['pings_inside']:,} | **{m2['bbox_prefilter_vectorized']['runtime']['mean_s']:.4f} s** | 1.00× |
| Quét vector hóa C thuần | Không | Có | {m2['shapely_vectorized_c_scan']['pings_inside']:,} | {m2['shapely_vectorized_c_scan']['runtime']['mean_s']:.4f} s | {round(m2['bbox_prefilter_vectorized']['runtime']['mean_s']/m2['shapely_vectorized_c_scan']['runtime']['mean_s'], 2):.2f}× |
| H3 Res 9 polyfill + refine biên *(có sẵn cột H3)* | H3 + Refine | Có | {m2['h3_res9_polyfill_plus_boundary_refine']['pings_inside']:,} | {m2['h3_res9_polyfill_plus_boundary_refine']['runtime_given_indexed_h3_col']['mean_s']:.4f} s | {p2['speedups_vs_bbox_prefilter_vectorized']['h3_res9_exact_given_h3_col']:.2f}× |
| Shapely STRtree (dựng + query) | R-Tree | Có | {m2['shapely_strtree_rtree']['pings_inside']:,} | {m2['shapely_strtree_rtree']['total_runtime']['mean_s']:.4f} s *(query {m2['shapely_strtree_rtree']['query_runtime']['mean_s']:.4f} s)* | {p2['speedups_vs_bbox_prefilter_vectorized']['shapely_strtree_total']:.2f}× *(query {p2['speedups_vs_bbox_prefilter_vectorized']['shapely_strtree_query_only']:.2f}×)* |
| Apache Sedona 1.9.1 (Spark local[8]) | R-Tree + KDB | Có | {m2['apache_sedona_spark_353']['pings_inside']:,} | {m2['apache_sedona_spark_353']['runtime']['mean_s']:.4f} s | {p2['speedups_vs_bbox_prefilter_vectorized']['apache_sedona_spark_353']:.2f}× |
| Vòng lặp Python từng điểm | Không | Có | {m2['sequential_per_point_shapely']['pings_inside']:,} | {m2['sequential_per_point_shapely']['runtime']['mean_s']:.4f} s | — |
| H3 Res 9 polyfill thuần *(không refine)* | H3 only | **Không** | {m2['h3_res9_polyfill_only']['pings_inside']:,} | {m2['h3_res9_polyfill_only']['runtime_given_indexed_h3_col']['mean_s']:.4f} s | Lệch +{m2['h3_res9_polyfill_only']['discrepancy_vs_exact']:,} ({m2['h3_res9_polyfill_only']['false_positives_outside_polygon']:,} FP + {m2['h3_res9_polyfill_only']['false_negatives_inside_polygon']:,} FN) |

![So sánh phủ lưới vuông và H3 Res 9 trên Quận 1](figures/q1_square_vs_h3_grid.png)

### 5.3 Bài đo (iv): Điểm Hòa vốn Nhiều Đa giác (M ∈ {{1, 10, 100, 300, 1000, 3000}}, ngày {p4['date_vn']})

Thời gian dựng `STRtree` (trung bình {specs['n_timing_runs']} lần chạy): **{p4['strtree_build_runtime']['mean_s']:.4f} s**.

| M polygon | Cặp (ping, poly) khớp | bbox + vec *(baseline chính)* | Quét vec thuần | STRtree tổng | STRtree query | Sedona 1.9.1 | Speedup STRtree vs bbox+vec | Speedup Sedona vs bbox+vec |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
{part_iv_table}

![Biểu đồ log-log thời gian spatial join theo số đa giác M](figures/multi_polygon_breakeven_loglog.png)

**Kết luận điểm hòa vốn:**
- **Cơ chế lọc MBR (`bbox + vectorized`)** mang lại phần tăng tốc lớn nhất mà không cần cấu trúc cây (~{bbox_vs_raw_m1000:.1f}× nhanh hơn quét vector hóa thuần tại M = 1,000).
- **Điểm hòa vốn của `STRtree` (dựng + query) so với `bbox + vectorized`:** **M = {be_str_bbox}** (tại M = {be_str_bbox}, STRtree đạt {r300['shapely_strtree_build_plus_query_mean_s']:.4f} s vs {r300['bbox_prefilter_vectorized']['mean_s']:.4f} s, nhanh hơn **{r300['speedup_strtree_total_vs_bbox_vec']:.2f}×**, và tăng lên **{r3000['speedup_strtree_total_vs_bbox_vec']:.2f}×** tại M = 3,000). Nếu cây đã được dựng sẵn và tái sử dụng, phần query của STRtree đã nhanh hơn `bbox + vectorized` ngay từ **M = 10** ({r10['shapely_strtree_query_only']['mean_s']:.4f} s vs {r10['bbox_prefilter_vectorized']['mean_s']:.4f} s, **{str_q_m10_speedup:.2f}×**).
- **Apache Sedona trên 1 máy (local[8]): {sedona_be_text}** ({r3000['apache_sedona_spark_353']['mean_s']:.4f} s vs {r3000['bbox_prefilter_vectorized']['mean_s']:.4f} s tại M = 3,000), do chi phí lập lịch job Spark và tuần tự hóa JVM. Sedona phát huy ưu thế khi tổng khối lượng dữ liệu vượt bộ nhớ một máy hoặc cần mở rộng ngang trên cụm nhiều node.

---

## 6. Thảo luận, Các Yếu tố Gây nhiễu & Hướng dẫn Lựa chọn

### 6.1 Các yếu tố gây nhiễu cần lưu ý (từ `baseline_note`)
1. **Baseline quá yếu dẫn tới thổi phồng speedup:** So chỉ mục với vòng lặp Python từng điểm ({m2['sequential_per_point_shapely']['runtime']['mean_s']:.4f} s) dễ tạo cảm giác chỉ mục nhanh hàng chục lần ngay ở M = 1, trong khi tối ưu rẻ không cần cây (`bbox + vectorized`) chỉ mất {m2['bbox_prefilter_vectorized']['runtime']['mean_s']:.4f} s.
2. **Chi phí lập lịch Spark trên 1 máy:** So sánh thời gian chạy Sedona trên `local[8]` với thư viện C đơn máy (`shapely`/`numpy`) mang yếu tố bất lợi cố hữu cho Sedona vì overhead khởi tạo stage và tuần tự hóa JVM.
3. **Khác biệt ngôn ngữ khi đo tốc độ gán ô:** Phải đặt lưới vuông chạy vòng lặp Python cạnh `h3.latlng_to_cell` để tách chi phí thuật toán khỏi chi phí vector hóa C/NumPy.
4. **Nhiễu diện tích ô khi so độ phủ:** Cần ô vuông đối chứng cùng diện tích ({sq_eq['grid_deg_step']}°) mới thấy rõ hình lục giác không phải nguyên nhân chính làm tăng độ phủ ≥ 2 xe.
5. **Khác biệt phạm vi ngày & định nghĩa độ phủ:** Ngày {p1['date_vn']} (ngày thường sạch) và {p2['date_vn']} (ngày sự kiện Tổng duyệt) được tách rõ vai trò; định nghĩa độ phủ toàn bộ ping trong ngày khác với chỉ số (i') của báo cáo mini-project.

### 6.2 Khuyến nghị Lựa chọn Công cụ
- **Gán ô nhanh trong phạm vi 1 thành phố, không yêu cầu phân cấp:** Lưới vuông Lat/Lng (NumPy / biểu thức Spark).
- **Phân tích lan truyền lân cận đẳng hướng (6 hàng xóm đều), gom/tách đa độ phân giải hoặc đa thành phố:** **Uber H3** (dùng **Google S2** nếu cần quan hệ cha–con chính xác tuyệt đối).
- **Spatial join trên 1 máy với M ≤ {r100['M_polygons']}:** Lọc MBR (`bbox`) + quét vector hóa C (không cần dựng cây).
- **Spatial join trên 1 máy với M ≥ {be_str_bbox} (hoặc cây dựng sẵn tái sử dụng từ M = 10 với tốc độ query nhanh hơn {str_q_m10_speedup:.2f}×):** R-Tree cục bộ (`STRtree`).
- **Dữ liệu vượt RAM 1 máy / xử lý trên cụm Spark:** **Apache Sedona** (QuadTree/KDB-Tree partitioning + R-Tree cục bộ).

---

## 7. Kết luận & Tài liệu Tham khảo

Thực nghiệm trên dữ liệu quỹ đạo xe buýt TP.HCM cho thấy lựa chọn chỉ mục không gian cần bám sát đặc thù truy vấn và quy mô thực tế: (1) ở nội đô, lợi thế thực chất của Uber H3 nằm ở 6 hàng xóm cách đều và phân cấp toàn cầu chứ không phải độ đều diện tích hay độ phủ; (2) với spatial join, lọc MBR (`bbox + vectorized`) mang lại phần lớn tốc độ ở M nhỏ, cây R-Tree vượt qua tại điểm hòa vốn M = {be_str_bbox}, và Apache Sedona là lời giải khi bài toán vượt giới hạn bộ nhớ đơn máy.

### Tài liệu Tham khảo (Đã kiểm chứng Crossref API)
1. **Guttman, A. (1984).** *R-trees: a dynamic index structure for spatial searching.* Proceedings of the 1984 ACM SIGMOD International Conference on Management of Data (SIGMOD '84), pp. 47–57. DOI: https://doi.org/10.1145/602259.602266
2. **Morton, G. M. (1966).** *A Computer Oriented Geodetic Data Base and a New Technique in File Sequencing.* Technical Report, IBM Ltd., Ottawa, Canada.
3. **Niemeyer, G. (2008).** *Geohash.* Official site: https://geohash.org/ *(nguồn phụ: https://en.wikipedia.org/wiki/Geohash)*.
4. **Google S2 Geometry Library.** Official Documentation (Cube-to-sphere projection, 31 levels 0–30, Hilbert curve): https://s2geometry.io/
5. **Brodsky, I. (2018).** *H3: Uber's Hexagonal Hierarchical Spatial Index.* Uber Engineering Blog (June 2018) & Official H3 Documentation: https://h3geo.org/
6. **Yu, J., Wu, J., & Sarwat, M. (2015).** *GeoSpark: a cluster computing framework for processing large-scale spatial data.* Proceedings of the 23rd SIGSPATIAL International Conference on Advances in Geographic Information Systems (SIGSPATIAL '15), pp. 1–4. DOI: https://doi.org/10.1145/2820783.2820860
7. **Yu, J., Zhang, Z., & Sarwat, M. (2018/2019).** *Spatial data management in apache spark: the GeoSpark perspective and beyond.* *GeoInformatica*, Vol. 23, Issue 1, pp. 37–78 (online Oct 2018; print Jan 2019). DOI: https://doi.org/10.1007/s10707-018-0330-9 & Apache Sedona Docs: https://sedona.apache.org/
"""

    doc_md_path = SEMINAR_DIR / "document.md"
    doc_md_path.write_text(doc_md, encoding="utf-8")
    print(f"[SS.2c] Wrote {doc_md_path} ({len(doc_md):,} bytes)")

    # =========================================================================
    # Build Video Script (seminar/video_script.md, ~15 min with full talking details)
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
    for idx, (sl, tslot) in enumerate(zip(slides_spec, time_alloc), start=1):
        v_lines.append(f"## Slide {idx} ({tslot}) — {sl['title']}")
        v_lines.append("- **Người trình bày:** `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]`")
        v_lines.append(f"- **Mục tiêu slide:** {sl['subtitle']}")
        v_lines.append("- **Ý chính cần nói:**")
        for b in sl["bullets"]:
            v_lines.append(f"  - {b}")
        for extra in sl.get("script_extra") or []:
            v_lines.append(f"  - {extra}")
        if sl["img"]:
            v_lines.append(f"- **Trình chiếu hình:** Chỉ trực tiếp lên `figures/{sl['img']}` và giải thích chi tiết.")
        v_lines.append("")

    v_path = SEMINAR_DIR / "video_script.md"
    v_path.write_text("\n".join(v_lines), encoding="utf-8")
    print(f"[SS.2c] Wrote {v_path}")

    export_pdfs_and_check_gate()


def main() -> None:
    parser = argparse.ArgumentParser(description="Build CO5135 Track S Seminar slides, document, and video script.")
    parser.add_argument(
        "--export-pdfs-only",
        action="store_true",
        help="Re-export slides.pdf and document.pdf from existing seminar/*.md and run PDF raw-char gate.",
    )
    parser.add_argument(
        "--seminar-dir",
        type=Path,
        default=SEMINAR_DIR,
        help="Directory containing slides.md, document.md, and figures/ (used with --export-pdfs-only).",
    )
    args = parser.parse_args()
    if args.export_pdfs_only:
        export_pdfs_and_check_gate(seminar_dir=args.seminar_dir.resolve())
    else:
        generate_all()


if __name__ == "__main__":
    main()
