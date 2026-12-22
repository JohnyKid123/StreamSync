FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    STREAMSYNC_DATABASE_URL=sqlite+aiosqlite:///./data/streamsync.db \
    STREAMSYNC_DATA_DIR=/app/data

WORKDIR /app

COPY pyproject.toml README.md LICENSE ./
COPY src ./src

RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir .

RUN mkdir -p /app/data

EXPOSE 8000

CMD ["uvicorn", "streamsync.main:app", "--host", "0.0.0.0", "--port", "8000"]
