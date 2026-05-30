from minio import Minio
from minio.error import S3Error
import io
import logging
from typing import Optional

logger = logging.getLogger(__name__)


class MinIOClient:
    def __init__(self, endpoint: str, access_key: str, secret_key: str, bucket: str, use_ssl: bool = False):
        self.client = Minio(
            endpoint,
            access_key=access_key,
            secret_key=secret_key,
            secure=use_ssl
        )
        self.bucket = bucket
        self._ensure_bucket()

    def _ensure_bucket(self):
        try:
            if not self.client.bucket_exists(self.bucket):
                self.client.make_bucket(self.bucket)
                logger.info(f"Created bucket: {self.bucket}")
        except S3Error as e:
            logger.error(f"Failed to create bucket: {e}")

    def download_file(self, object_key: str) -> bytes:
        try:
            response = self.client.get_object(self.bucket, object_key)
            data = response.read()
            response.close()
            response.release_conn()
            logger.info(f"Downloaded {object_key} ({len(data)} bytes)")
            return data
        except S3Error as e:
            logger.error(f"Failed to download {object_key}: {e}")
            raise

    def upload_file(self, object_key: str, data: bytes, content_type: str = "application/octet-stream"):
        try:
            self.client.put_object(
                self.bucket,
                object_key,
                io.BytesIO(data),
                length=len(data),
                content_type=content_type
            )
            logger.info(f"Uploaded {object_key} ({len(data)} bytes)")
        except S3Error as e:
            logger.error(f"Failed to upload {object_key}: {e}")
            raise
