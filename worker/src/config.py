import os
from typing import List


class Config:
    KAFKA_BROKERS: List[str] = os.getenv("KAFKA_BROKERS", "localhost:29092").split(",")
    KAFKA_TOPIC: str = os.getenv("KAFKA_TOPIC", "pulsar-tasks")
    KAFKA_GROUP_ID: str = os.getenv("KAFKA_GROUP_ID", "pulsar-workers")

    MINIO_ENDPOINT: str = os.getenv("MINIO_ENDPOINT", "localhost:9000")
    MINIO_ACCESS_KEY: str = os.getenv("MINIO_ACCESS_KEY", "pulsaradmin")
    MINIO_SECRET_KEY: str = os.getenv("MINIO_SECRET_KEY", "pulsaradmin123")
    MINIO_BUCKET: str = os.getenv("MINIO_BUCKET", "pulsar-data")
    MINIO_USE_SSL: bool = os.getenv("MINIO_USE_SSL", "false").lower() == "true"

    INFLUXDB_URL: str = os.getenv("INFLUXDB_URL", "http://localhost:8086")
    INFLUXDB_TOKEN: str = os.getenv("INFLUXDB_TOKEN", "pulsar-super-token")
    INFLUXDB_ORG: str = os.getenv("INFLUXDB_ORG", "pulsar-org")
    INFLUXDB_BUCKET: str = os.getenv("INFLUXDB_BUCKET", "pulsar-features")

    WORKER_ID: str = os.getenv("WORKER_ID", "worker-1")
    MAX_RETRIES: int = int(os.getenv("MAX_RETRIES", "3"))

    DM_MIN: float = float(os.getenv("DM_MIN", "0.0"))
    DM_MAX: float = float(os.getenv("DM_MAX", "1000.0"))
    DM_STEP: float = float(os.getenv("DM_STEP", "5.0"))

    PERIOD_MIN: float = float(os.getenv("PERIOD_MIN", "1.0"))
    PERIOD_MAX: float = float(os.getenv("PERIOD_MAX", "10000.0"))

    SNR_THRESHOLD: float = float(os.getenv("SNR_THRESHOLD", "6.0"))
