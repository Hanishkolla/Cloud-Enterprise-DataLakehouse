import os
from fastapi import FastAPI, HTTPException
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    app_name: str = "enterprise-lakehouse-api"
    app_env: str = "local"
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")


settings = Settings()
app = FastAPI(
    title="Enterprise AI-Powered Lakehouse API",
    version="1.0.0",
    description="Read-only reporting and data intelligence API for the synthetic e-commerce lakehouse.",
)


@app.get("/health", tags=["operations"])
def health() -> dict[str, str]:
    return {"status": "ok", "service": settings.app_name}


@app.get("/ready", tags=["operations"])
def readiness() -> dict[str, str]:
    dsn = os.getenv("COPILOT_DSN")
    if dsn:
        try:
            import psycopg
            with psycopg.connect(dsn, connect_timeout=3) as connection, connection.cursor() as cursor:
                cursor.execute("SET TRANSACTION READ ONLY")
                cursor.execute("SET LOCAL statement_timeout = '3s'")
                cursor.execute("SELECT 1 FROM bi.executive LIMIT 1")
        except Exception:
            raise HTTPException(status_code=503, detail="Reporting warehouse unavailable") from None
        return {"status": "ready", "environment": settings.app_env, "warehouse": "reachable"}
    if os.getenv("LOCAL_DEMO_DB"):
        try:
            import sqlite3
            from pathlib import Path
            path = Path(os.environ["LOCAL_DEMO_DB"]).resolve()
            with sqlite3.connect(path.as_uri()+"?mode=ro",uri=True) as connection:
                connection.execute("SELECT 1")
        except Exception:
            raise HTTPException(status_code=503, detail="Demo database unavailable") from None
        return {"status": "ready", "environment": settings.app_env, "warehouse": "sqlite_demo"}
    if settings.app_env != "local":
        raise HTTPException(status_code=503, detail="Reporting warehouse not configured")
    return {"status": "ready", "environment": settings.app_env, "warehouse": "not_configured"}

from backend.app.portfolio import router
from fastapi.staticfiles import StaticFiles
from pathlib import Path
app.include_router(router)
from fastapi.responses import FileResponse

@app.get('/demo', include_in_schema=False)
def demo_page():
    return FileResponse(Path(__file__).resolve().parents[1] / 'static' / 'demo.html')
ui = Path(__file__).resolve().parents[2] / 'frontend' / 'dist'
if ui.is_dir():
    app.mount('/', StaticFiles(directory=ui, html=True), name='frontend')
