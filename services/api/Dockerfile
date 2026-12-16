FROM python:3.11-slim

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    librdkafka-dev \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Pre-install DuckDB httpfs extension during image build for offline/fast startup
RUN python -c "import duckdb; con = duckdb.connect(':memory:'); con.execute('INSTALL httpfs; LOAD httpfs;')"

COPY duckdb_lakehouse.py main.py ./

ENV PYTHONUNBUFFERED=1
EXPOSE 8000

CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]

