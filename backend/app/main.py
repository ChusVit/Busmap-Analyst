from contextlib import asynccontextmanager
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.api import routes_analytics, routes_planner, routes_replay, routes_traffic, ws
from app.core.config import get_settings
from app.core.database import init_db
from app.services.replay_manager import replay_manager

settings = get_settings()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    init_db()
    replay_manager.bootstrap_initial_frame()
    if settings.enable_auto_replay:
        await replay_manager.start()
    yield
    await replay_manager.stop()


app = FastAPI(
    title=settings.app_name,
    version=settings.app_version,
    description=(
        "Lambda Architecture Serving Layer for Short-Term Traffic Congestion Estimation "
        "and Forecasting in Ho Chi Minh City using Bus GPS Trajectories (CO5135 Big Data)."
    ),
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(routes_traffic.router)
app.include_router(routes_replay.router)
app.include_router(routes_analytics.router)
app.include_router(routes_planner.router)
app.include_router(ws.router)


@app.get("/health", tags=["Health"])
def health_check():
    return {
        "status": "ok",
        "service": settings.app_name,
        "version": settings.app_version,
        "env": settings.app_env,
    }
