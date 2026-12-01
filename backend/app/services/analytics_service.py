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
