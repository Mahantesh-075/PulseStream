FROM python:3.11-slim
WORKDIR /app
RUN pip install --no-cache-dir boto3
COPY init_bucket.py .
CMD ["python", "init_bucket.py"]

