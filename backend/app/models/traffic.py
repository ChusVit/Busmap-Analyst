from datetime import datetime, timezone
from sqlalchemy import Boolean, DateTime, Float, ForeignKey, Integer, String, Text
from sqlalchemy.orm import Mapped, mapped_column

from app.core.database import Base


class Corridor(Base):
    __tablename__ = "corridors"

    corridor_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    district: Mapped[str] = mapped_column(String(128), nullable=False)
    road_class: Mapped[str] = mapped_column(String(64), default="arterial")
    bus_routes: Mapped[str] = mapped_column(Text, nullable=False)
    free_flow_speed: Mapped[float] = mapped_column(Float, nullable=False)
    length_km: Mapped[float] = mapped_column(Float, nullable=False)
    center_lat: Mapped[float] = mapped_column(Float, nullable=False)
    center_lng: Mapped[float] = mapped_column(Float, nullable=False)
    coordinates_json: Mapped[str] = mapped_column(Text, nullable=False)
    is_parade_zone: Mapped[bool] = mapped_column(Boolean, default=False)
    is_metro_feeder: Mapped[bool] = mapped_column(Boolean, default=False)


class LiveCorridorState(Base):
    __tablename__ = "live_corridor_states"

    corridor_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("corridors.corridor_id", ondelete="CASCADE"), primary_key=True
    )
    window_end: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    current_speed_kmh: Mapped[float] = mapped_column(Float, nullable=False)
    speed_ratio: Mapped[float] = mapped_column(Float, nullable=False)
    congestion_level: Mapped[str] = mapped_column(String(32), nullable=False)
    active_bus_count: Mapped[int] = mapped_column(Integer, default=0)
    confidence: Mapped[str] = mapped_column(String(16), nullable=False)
    forecast_15m_speed: Mapped[float] = mapped_column(Float, nullable=False)
    forecast_15m_level: Mapped[str] = mapped_column(String(32), nullable=False)
    forecast_30m_speed: Mapped[float] = mapped_column(Float, nullable=False)
    forecast_30m_level: Mapped[str] = mapped_column(String(32), nullable=False)
    dwell_filtered_cnt: Mapped[int] = mapped_column(Integer, default=0)
    scenario: Mapped[str] = mapped_column(String(32), default="weekday_rush")
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(timezone.utc)
    )


class CongestionHistory(Base):
    __tablename__ = "congestion_history"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    corridor_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("corridors.corridor_id", ondelete="CASCADE"), index=True, nullable=False
    )
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True, nullable=False)
    speed_kmh: Mapped[float] = mapped_column(Float, nullable=False)
    speed_ratio: Mapped[float] = mapped_column(Float, nullable=False)
    congestion_level: Mapped[str] = mapped_column(String(32), nullable=False)
    active_bus_count: Mapped[int] = mapped_column(Integer, default=0)
    forecast_15m_speed: Mapped[float] = mapped_column(Float, nullable=True)
    forecast_30m_speed: Mapped[float] = mapped_column(Float, nullable=True)
    scenario: Mapped[str] = mapped_column(String(32), default="weekday_rush")
