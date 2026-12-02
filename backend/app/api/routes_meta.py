"""
Metadata & Configuration Routes (S8.1).
Exposes congestion/confidence thresholds and grid geometry directly from `config/project.yaml`
so the frontend never hardcodes analytical parameters.
"""
from typing import Any, Dict

from fastapi import APIRouter

from app.services.analytics_service import get_project_config, make_source_meta

router = APIRouter(prefix="/api/meta", tags=["Metadata"])


@router.get("/thresholds")
def get_thresholds() -> Dict[str, Any]:
    cfg = get_project_config()
    return {
        "_meta": {
            "source": make_source_meta("config/project.yaml"),
        },
        "data": cfg["thresholds"],
    }


@router.get("/grid")
def get_grid() -> Dict[str, Any]:
    cfg = get_project_config()
    sp = dict(cfg["spatial"])
    cal = cfg.get("calendar", {})
    sp["parade_polygon"] = cal.get("parade_closure_polygon_wgs84", [])
    return {
        "_meta": {
            "source": make_source_meta("config/project.yaml"),
        },
        "data": sp,
    }
