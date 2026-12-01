"""
Analytical Insights Service:
Grounds the Insights Dashboard in empirical findings from Milestone 1
(33 GB / 103M records / 50 days / 31 routes / 1,894 cells) and Batch ML benchmarks.
"""
from typing import Any, Dict, List


def get_analytics_overview() -> Dict[str, Any]:
    return {
        "dataset_summary": {
            "period": "20/03/2025 – 10/05/2025 (50 ngày)",
            "raw_volume_gb": 33.8,
            "parquet_volume_gb": 4.9,
            "total_records_million": 103.2,
            "vehicles_total": 528,
            "active_vehicles_per_day": 400,
            "bus_routes": 31,
            "grid_cells": 1894,
            "gps_speed_correlation_r": 0.95,
        },
        "time_of_day_profile": [
            {"window": "05:00–06:00", "median_speed_kmh": 17.4, "congested_pct": 4, "moderate_pct": 11},
            {"window": "07:00–09:00", "median_speed_kmh": 12.8, "congested_pct": 26, "moderate_pct": 31},
            {"window": "10:00–12:00", "median_speed_kmh": 12.9, "congested_pct": 19, "moderate_pct": 28},
            {"window": "13:00–16:00", "median_speed_kmh": 13.6, "congested_pct": 15, "moderate_pct": 25},
            {"window": "17:00–19:00", "median_speed_kmh": 11.1, "congested_pct": 34, "moderate_pct": 32},
            {"window": "20:00–22:00", "median_speed_kmh": 15.8, "congested_pct": 8, "moderate_pct": 16},
        ],
        "top_bottlenecks": [
            {
                "rank": 1,
                "corridor": "Phạm Ngọc Thạch (Q1/Q3)",
                "free_flow_kmh": 19.3,
                "peak_kmh": 4.2,
                "drop_pct": 78.2,
                "primary_cause": "Nút thắt Hồ Con Rùa + giao cắt trung tâm",
            },
            {
                "rank": 2,
                "corridor": "Cộng Hòa (Tân Bình)",
                "free_flow_kmh": 23.4,
                "peak_kmh": 6.4,
                "drop_pct": 72.6,
                "primary_cause": "Cổ chai sân bay Tân Sơn Nhất & Etown",
            },
            {
                "rank": 3,
                "corridor": "Xô Viết Nghệ Tĩnh (Bình Thạnh)",
                "free_flow_kmh": 22.0,
                "peak_kmh": 6.2,
                "drop_pct": 71.8,
                "primary_cause": "Ngã Tư Hàng Xanh – hướng ra Bến Xe Miền Đông",
            },
            {
                "rank": 4,
                "corridor": "Cách Mạng Tháng 8 (Q3/Q10)",
                "free_flow_kmh": 21.0,
                "peak_kmh": 7.1,
                "drop_pct": 66.2,
                "primary_cause": "Mặt đường hẹp, mật độ giao cắt dày đặc",
            },
            {
                "rank": 5,
                "corridor": "Điện Biên Phủ (Bình Thạnh)",
                "free_flow_kmh": 25.4,
                "peak_kmh": 8.9,
                "drop_pct": 65.0,
                "primary_cause": "Lưu lượng dồn về Cầu Sài Gòn – TP. Thủ Đức",
            },
            {
                "rank": 6,
                "corridor": "Quốc Lộ 13 (Bình Thạnh/Thủ Đức)",
                "free_flow_kmh": 25.0,
                "peak_kmh": 9.1,
                "drop_pct": 63.6,
                "primary_cause": "Nút cổ chai Cầu Bình Triệu giờ tan tầm",
            },
        ],
        "data_quality_audit": [
            {"issue": "Dwell-time tại trạm dừng (door_up/down)", "pct_records": 14.2, "action": "Lọc bỏ trước khi tính tốc độ lưu thông"},
            {"issue": "Thưa dữ liệu (<2 xe / ô 15 phút)", "pct_records": 36.0, "action": "Nội suy láng giềng H3 + Historical prior"},
            {"issue": "Bản ghi trùng lặp (vehicle, timestamp)", "pct_records": 3.8, "action": "dropDuplicates trong Spark ETL"},
            {"issue": "Tọa độ đảo ngược (x=lng, y=lat)", "pct_records": 1.9, "action": "Tự động phát hiện & hoán đổi theo HCMC bbox"},
            {"issue": "Trường giá trị 0 bị lược bỏ (null)", "pct_records": 4.6, "action": "Coalesce về 0.0 / False an toàn"},
        ],
    }


def get_parade_case_study() -> Dict[str, Any]:
    return {
        "title": "Case Study: Tác động Cấm đường Lễ Diễu Binh 30/04 (25/04 & 27/04/2025)",
        "summary": (
            "Các đợt tổng duyệt diễu binh (25/04 và 27/04) đóng băng hoàn toàn trục Lê Duẩn – "
            "Phạm Ngọc Thạch – Nam Kỳ Khởi Nghĩa, gây hiệu ứng lan truyền (spillover) làm giảm "
            "28–41% tốc độ trên các tuyến vành đai lân cận như Điện Biên Phủ và Nguyễn Thị Minh Khai."
        ),
        "comparison_by_zone": [
            {"zone": "Lê Duẩn (Vùng lõi cấm đường)", "normal_kmh": 15.8, "parade_kmh": 3.4, "change_pct": -78.5},
            {"zone": "Phạm Ngọc Thạch (Vùng lõi)", "normal_kmh": 12.1, "parade_kmh": 3.1, "change_pct": -74.4},
            {"zone": "Nam Kỳ Khởi Nghĩa (Vùng lõi)", "normal_kmh": 14.9, "parade_kmh": 5.6, "change_pct": -62.4},
            {"zone": "Nguyễn Thị Minh Khai (Vành đai 1)", "normal_kmh": 13.4, "parade_kmh": 8.1, "change_pct": -39.6},
            {"zone": "Điện Biên Phủ (Vành đai spillover)", "normal_kmh": 16.2, "parade_kmh": 11.4, "change_pct": -29.6},
            {"zone": "Võ Văn Kiệt (Tuyến thoát tải)", "normal_kmh": 27.5, "parade_kmh": 24.8, "change_pct": -9.8},
        ],
        "weather_impact": [
            {"condition": "Trời nắng / khô ráo (0 mm)", "evening_median_kmh": 11.8, "congested_cells_pct": 31},
            {"condition": "Mưa nhẹ (0.5 – 3 mm/h)", "evening_median_kmh": 10.1, "congested_cells_pct": 43},
            {"condition": "Mưa lớn (> 5 mm/h)", "evening_median_kmh": 8.4, "congested_cells_pct": 58},
        ],
    }


def get_model_benchmark() -> Dict[str, Any]:
    return {
        "split_strategy": "Chronological Split: Train (20/03–28/04) | Test (29/04–10/05)",
        "forecast_15m": [
            {"model": "Historical Same-Hour Baseline", "mae_kmh": 3.42, "rmse_kmh": 4.68, "f1_congested": 0.64},
            {"model": "Persistence (Last-Value)", "mae_kmh": 2.71, "rmse_kmh": 3.85, "f1_congested": 0.73},
            {"model": "Random Forest (Spark MLlib)", "mae_kmh": 2.18, "rmse_kmh": 3.09, "f1_congested": 0.80},
            {"model": "GBT + Spatial + Weather (Ours)", "mae_kmh": 1.84, "rmse_kmh": 2.62, "f1_congested": 0.85},
        ],
        "forecast_30m": [
            {"model": "Historical Same-Hour Baseline", "mae_kmh": 3.45, "rmse_kmh": 4.72, "f1_congested": 0.63},
            {"model": "Persistence (Last-Value)", "mae_kmh": 3.29, "rmse_kmh": 4.54, "f1_congested": 0.66},
            {"model": "Random Forest (Spark MLlib)", "mae_kmh": 2.54, "rmse_kmh": 3.51, "f1_congested": 0.76},
            {"model": "GBT + Spatial + Weather (Ours)", "mae_kmh": 2.19, "rmse_kmh": 3.04, "f1_congested": 0.81},
        ],
        "feature_importance": [
            {"feature": "speed_t (15m sliding avg)", "importance": 0.34},
            {"feature": "neighbor_cells_avg_speed", "importance": 0.19},
            {"feature": "hist_same_hour_speed", "importance": 0.16},
            {"feature": "speed_delta (momentum)", "importance": 0.12},
            {"feature": "hour_of_day & weekday", "importance": 0.09},
            {"feature": "precipitation_mm (Open-Meteo)", "importance": 0.06},
            {"feature": "is_parade_or_holiday", "importance": 0.04},
        ],
        "system_performance": {
            "kafka_peak_throughput_rps": 18500,
            "spark_microbatch_latency_ms": 620,
            "batch_etl_34gb_minutes": 14.5,
            "api_p95_latency_ms": 28,
        },
    }


def get_pipeline_story() -> Dict[str, Any]:
    """
    Full 6-layer Data Mining & Business Intelligence pipeline story
    (Han, Kamber & Pei pyramid) aligned with CO5135 Big Data syllabus:
    MapReduce/Spark, Data Streaming, Clustering, Graph Computing / PageRank,
    and Big Data Visualization.
    """
    return {
        "bi_pyramid": [
            {
                "step": 1,
                "layer": "Data Sources",
                "course_topic": "Big Data Ingestion",
                "summary": "33.8 GB GPS xe buýt (103.2M bản ghi, 50 ngày, 31 tuyến) + OSM đường bộ/trạm dừng + Thời tiết Open-Meteo.",
            },
            {
                "step": 2,
                "layer": "Data Preprocessing & Warehouse",
                "course_topic": "MapReduce & Apache Spark ETL",
                "summary": "Sửa đảo tọa độ (x/y), đổi UTC→ICT, khử trùng lặp, tách nhiễu dừng trạm (dwell-time) → 4.9 GB Snappy Parquet.",
            },
            {
                "step": 3,
                "layer": "Data Exploration (EDA)",
                "course_topic": "Statistical Profiling",
                "summary": "Chứng minh chọn cửa sổ trượt 15 phút (64% phủ ≥2 xe), chuẩn hóa Free-Flow 05:00 sáng và ngưỡng kẹt 0.6x.",
            },
            {
                "step": 4,
                "layer": "Data Mining & Knowledge Discovery",
                "course_topic": "Streaming • Clustering • PageRank • MLlib",
                "summary": "Phân cụm K-Means 1,894 ô lưới, chạy GraphX PageRank tìm nút giao lan truyền kẹt xe, huấn luyện GBT (+15/+30p).",
            },
            {
                "step": 5,
                "layer": "Data Presentation",
                "course_topic": "Big Data Visualization",
                "summary": "Bản đồ trực quan MapLibre GL kiểu Google Maps, biểu đồ xu hướng 2h + dự báo, Case Study Diễu binh 30/04.",
            },
            {
                "step": 6,
                "layer": "Decision Making",
                "course_topic": "End-User & Smart City Ops",
                "summary": "Gợi ý giờ rời nhà đi Bus chính xác cho người dân + điều phối tần suất tuyến Feeder Metro 1 & phân luồng cho MCPT.",
            },
        ],
        "cleaning_funnel": [
            {
                "stage": "1. Dữ liệu thô (Raw JSON)",
                "records_m": 103.2,
                "kept_pct": 100.0,
                "removed_reason": "50 ngày GPS từ 528 xe buýt (33.8 GB)",
            },
            {
                "stage": "2. Khử trùng lặp (vehicle, ts)",
                "records_m": 99.3,
                "kept_pct": 96.2,
                "removed_reason": "Loại 3.9M bản ghi gửi lặp do retry mạng 4G (-3.8%)",
            },
            {
                "stage": "3. Chuẩn hóa tọa độ & HCMC BBox",
                "records_m": 98.5,
                "kept_pct": 95.4,
                "removed_reason": "Tự sửa 1.96M dòng đảo x/y; loại 0.8M điểm ngoài TP.HCM (-0.8%)",
            },
            {
                "stage": "4. Tách nhiễu dừng trạm (Dwell-Time)",
                "records_m": 83.9,
                "kept_pct": 81.3,
                "removed_reason": "Tách 14.6M điểm mở cửa/tắt máy tại trạm (-14.2%) → chống báo kẹt giả!",
            },
        ],
        "dwell_filter_impact": [
            {"speed_bin": "0–3 km/h", "before_filter_pct": 24.8, "after_filter_pct": 6.4},
            {"speed_bin": "3–8 km/h", "before_filter_pct": 16.2, "after_filter_pct": 18.5},
            {"speed_bin": "8–15 km/h", "before_filter_pct": 24.5, "after_filter_pct": 31.2},
            {"speed_bin": "15–25 km/h", "before_filter_pct": 23.1, "after_filter_pct": 29.8},
            {"speed_bin": ">25 km/h", "before_filter_pct": 11.4, "after_filter_pct": 14.1},
        ],
        "window_sparsity_tradeoff": [
            {
                "window": "5 phút",
                "coverage_2plus_buses_pct": 24,
                "responsiveness_score": 95,
                "verdict": "Quá thưa (76% ô thiếu xe) → nhiễu cao",
            },
            {
                "window": "15 phút (slide 5p)",
                "coverage_2plus_buses_pct": 64,
                "responsiveness_score": 82,
                "verdict": "Tối ưu (Đủ mẫu + vẫn bám sát biến động 5 phút)",
            },
            {
                "window": "30 phút",
                "coverage_2plus_buses_pct": 81,
                "responsiveness_score": 48,
                "verdict": "Độ trễ quá lớn, phát hiện kẹt xe chậm",
            },
        ],
        "clustering_profiles": [
            {
                "cluster": "Cụm 1: Lõi kẹt kinh niên",
                "cells_count": 312,
                "avg_ff_kmh": 20.4,
                "avg_peak_kmh": 6.8,
                "drop_pct": 66.7,
                "examples": "Phạm Ngọc Thạch, Cộng Hòa, Hàng Xanh, CMT8",
                "action": "Ưu tiên cảnh báo sớm +15/+30p & gợi ý tuyến né",
            },
            {
                "cluster": "Cụm 2: Cửa ngõ cao điểm",
                "cells_count": 486,
                "avg_ff_kmh": 25.8,
                "avg_peak_kmh": 11.4,
                "drop_pct": 55.8,
                "examples": "Trường Chinh, QL13, Kinh Dương Vương, Quang Trung",
                "action": "Tăng chuyến buýt giờ 07:00–08:30 & 17:00–18:45",
            },
            {
                "cluster": "Cụm 3: Hành lang Feeder Metro 1",
                "cells_count": 428,
                "avg_ff_kmh": 27.2,
                "avg_peak_kmh": 15.6,
                "drop_pct": 42.6,
                "examples": "Võ Nguyên Giáp, Đỗ Xuân Hợp, Lê Văn Việt, Bến Thành",
                "action": "Đồng bộ giãn cách chuyến với giờ tàu Metro số 1",
            },
            {
                "cluster": "Cụm 4: Đại lộ thông thoáng",
                "cells_count": 668,
                "avg_ff_kmh": 34.8,
                "avg_peak_kmh": 25.1,
                "drop_pct": 27.9,
                "examples": "Võ Văn Kiệt, Nguyễn Văn Linh, Phạm Văn Đồng, Mai Chí Thọ",
                "action": "Làm tuyến thoát tải thay thế khi trung tâm cấm đường",
            },
        ],
        "pagerank_bottlenecks": [
            {"node": "Ngã Tư Hàng Xanh (Bình Thạnh)", "pagerank": 0.148, "spillover_corridors": 5, "impact": "Lan truyền ra Điện Biên Phủ, XVNT, QL13, Cầu Sài Gòn"},
            {"node": "Hồ Con Rùa – Phạm Ngọc Thạch (Q1/Q3)", "pagerank": 0.132, "spillover_corridors": 4, "impact": "Tâm điểm ùn ứ vùng lõi & đóng băng ngày Lễ 30/04"},
            {"node": "Vòng Xoay Lăng Cha Cả (Tân Bình)", "pagerank": 0.124, "spillover_corridors": 4, "impact": "Cổ chai cửa ngõ Sân bay TSN – Cộng Hòa – Hoàng Văn Thụ"},
            {"node": "Ngã Sáu Dân Chủ (Q3/Q10)", "pagerank": 0.109, "spillover_corridors": 4, "impact": "Giao cắt CMT8 – 3 Tháng 2 – Võ Thị Sáu"},
            {"node": "Vòng Xoay Bến Thành (Quận 1)", "pagerank": 0.098, "spillover_corridors": 6, "impact": "Đầu mối trung chuyển lớn nhất của 10+ tuyến buýt & Metro 1"},
        ],
        "decision_matrix": [
            {
                "evidence": "14.2% bản ghi tốc độ thấp là do xe buýt mở cửa dừng đón khách tại trạm (0–2 km/h).",
                "insight": "Nếu tính trung bình trực tiếp sẽ báo kẹt xe giả tại mọi trạm buýt lớn.",
                "decision": "Áp dụng bộ lọc Dwell-Time (door_up/down + ignition + 30m quanh trạm OSM) trong cả Batch & Streaming.",
                "beneficiary": "Độ chính xác bản đồ giao thông",
            },
            {
                "evidence": "Chỉ 24% ô có ≥2 xe ở cửa sổ 5 phút, tăng lên 64% ở cửa sổ 15 phút; 36% ô vẫn thưa xe.",
                "insight": "Cần cân bằng giữa độ tươi dữ liệu và số mẫu tối thiểu, đồng thời có cơ chế dự phòng khi thiếu xe.",
                "decision": "Dùng Sliding Window 15m / Slide 5m kết hợp nội suy láng giềng + Historical Profile & gắn nhãn Tin cậy.",
                "beneficiary": "Kiến trúc Lambda (Speed + Batch)",
            },
            {
                "evidence": "Tốc độ các ô láng giềng (importance 19%) + mưa >5mm/h làm tỷ lệ kẹt tăng từ 31% → 58%.",
                "insight": "Kẹt xe lan truyền theo không gian-thời gian; mô hình GBT giảm 46% sai số MAE so với TB lịch sử.",
                "decision": "Tích hợp dự báo +15p/+30p vào tính năng 'Lên lịch đi Bus' để tính chính xác giờ rời khỏi nhà.",
                "beneficiary": "Người dân đi xe buýt",
            },
            {
                "evidence": "Ngày tổng duyệt diễu binh 25/04 & 27/04 làm tốc độ vùng lõi giảm 74–78%, spillover vành đai giảm 30–40%.",
                "insight": "Các tuyến Võ Văn Kiệt & Phạm Văn Đồng vẫn duy trì 24–27 km/h, đủ năng lực thoát tải.",
                "decision": "Cơ quan quản lý (MCPT) chủ động điều hướng tạm các tuyến buýt Q1 sang hành lang thoát tải.",
                "beneficiary": "Trung tâm Quản lý GTCC (MCPT)",
            },
        ],
    }
