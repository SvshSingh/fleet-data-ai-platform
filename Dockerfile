FROM python:3.12-slim
WORKDIR /app
COPY requirements-api.txt .
RUN pip install --no-cache-dir -r requirements-api.txt
COPY fleet fleet
COPY api api
COPY ml ml
COPY sql sql
USER nobody
CMD exec uvicorn api.main:app --host 0.0.0.0 --port ${PORT:-8080}
