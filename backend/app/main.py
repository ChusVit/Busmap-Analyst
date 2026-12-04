from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.api import routes_action, routes_analytics, routes_meta, routes_routes, routes_traffic
from app.core.config import get_settings

settings = get_settings()

app = FastAPI(
    title=settings.app_name,
    version=settings.app_version,
    description=(
        "CO5135 Big Data Serving Layer: serves verified Batch results (`results/*.json`, `*.csv`), "
        "configuration metadata (`config/project.yaml`), and live Spark Structured Streaming "
        "cell states from PostgreSQL (`live_cell_state`)."
    ),
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(routes_meta.router)
app.include_router(routes_traffic.router)
app.include_router(routes_routes.router)
app.include_router(routes_action.router)
app.include_router(routes_analytics.router)


@app.get("/health", tags=["Health"])
def health_check():
    return {
        "status": "ok",
        "service": settings.app_name,
        "version": settings.app_version,
        "env": settings.app_env,
    }
