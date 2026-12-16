import os
import sys
import time
import boto3
from botocore.client import Config

ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
USER = os.getenv("MINIO_ROOT_USER", "minioadmin")
PASS = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin_secret")
BUCKET = os.getenv("LAKEHOUSE_BUCKET", "pulsestream-lakehouse")

print(f"Initializing MinIO S3 bucket '{BUCKET}' at {ENDPOINT}...")

s3 = boto3.client(
    "s3",
    endpoint_url=ENDPOINT,
    aws_access_key_id=USER,
    aws_secret_access_key=PASS,
    config=Config(signature_version="s3v4"),
    region_name="us-east-1",
)

success = False
for attempt in range(1, 40):
    try:
        s3.head_bucket(Bucket=BUCKET)
        print(f"MinIO bucket '{BUCKET}' already exists.")
        success = True
        break
    except Exception:
        try:
            s3.create_bucket(Bucket=BUCKET)
            print(f"Successfully created MinIO bucket '{BUCKET}'.")
            success = True
            break
        except Exception as exc:
            print(f"Waiting for MinIO endpoint readiness (attempt {attempt}/40): {exc}")
            time.sleep(2)

if not success:
    print("Failed to initialize MinIO bucket after 40 attempts.", file=sys.stderr)
    sys.exit(1)

print("MinIO Lakehouse bucket initialization complete.")

