"""Unit tests for HCMC Bus GPS data cleaning & dwell-time isolation."""
import sys
from pathlib import Path

# Allow importing shared pipelines/common module
ROOT_DIR = Path(__file__).resolve().parents[2]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from pipelines.common.cleaning import clean_gps_record, normalize_coordinates  # noqa: E402


def test_normalize_coordinates_normal_and_swapped():
    assert normalize_coordinates(10.7830, 106.6952) == (10.7830, 106.6952)
    # Swapped (lng, lat) should be automatically corrected to (lat, lng)
    assert normalize_coordinates(106.6952, 10.7830) == (10.7830, 106.6952)
    # Out of HCMC bounds should be rejected
    assert normalize_coordinates(0.0, 0.0) is None
    assert normalize_coordinates(21.0285, 105.8542) is None  # Hanoi


def test_clean_gps_record_fixes_swapped_and_utc_timezone():
    raw = {
        "vehicle": "H100",
        "datetime": 1745575200,  # 2025-04-25 10:00:00 UTC = 17:00:00 ICT (UTC+7)
        "x": 106.6952,           # Swapped!
        "y": 10.7830,
        "speed": 14.5,
        "ignition": True,
        "door_up": False,
        "door_down": False,
    }
    cleaned = clean_gps_record(raw)
    assert cleaned is not None
    assert cleaned["lat"] == 10.7830
    assert cleaned["lng"] == 106.6952
    assert cleaned["hour_vn"] == 17
    assert cleaned["date_vn"] == "2025-04-25"
    assert cleaned["is_dwell"] is False


def test_clean_gps_record_isolates_dwell_time_and_omitted_zero_speed():
    raw = {
        "vehicle": "H101",
        "datetime": 1745575210,
        "x": 10.7830,
        "y": 106.6952,
        # speed omitted -> should default to 0.0
        "door_up": True,
        "door_down": True,
    }
    cleaned = clean_gps_record(raw)
    assert cleaned is not None
    assert cleaned["speed_kmh"] == 0.0
    assert cleaned["is_dwell"] is True
