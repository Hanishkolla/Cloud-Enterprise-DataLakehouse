FROM node:22-alpine AS ui
WORKDIR /ui
COPY frontend/ ./
RUN npm ci --no-audit --no-fund && npm run build
FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1
WORKDIR /app
COPY backend/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt && useradd -m appuser
COPY backend ./backend
COPY ai_engine ./ai_engine
COPY lineage ./lineage
COPY --from=ui /ui/dist ./frontend/dist
USER appuser
EXPOSE 8000
CMD ["uvicorn", "backend.app.main:app", "--host", "0.0.0.0", "--port", "8000"]
