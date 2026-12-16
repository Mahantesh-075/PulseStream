FROM python:3.11-slim

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    librdkafka-dev \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY schemas.py sinks.py main.py ./

ENV PYTHONUNBUFFERED=1
EXPOSE 8002

CMD ["python", "-m", "bytewax.run", "main:flow"]

