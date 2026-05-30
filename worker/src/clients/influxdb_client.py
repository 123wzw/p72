from influxdb_client import InfluxDBClient, Point
from influxdb_client.client.write_api import SYNCHRONOUS
import logging
from typing import Dict, Optional

logger = logging.getLogger(__name__)


class InfluxDBClientWrapper:
    def __init__(self, url: str, token: str, org: str, bucket: str):
        self.client = InfluxDBClient(url=url, token=token, org=org)
        self.write_api = self.client.write_api(write_options=SYNCHRONOUS)
        self.query_api = self.client.query_api()
        self.org = org
        self.bucket = bucket

    def write_task_progress(self, task_id: str, status: str, progress: float, message: str):
        point = Point("task_progress") \
            .tag("task_id", task_id) \
            .field("status", status) \
            .field("progress", progress) \
            .field("message", message)

        try:
            self.write_api.write(bucket=self.bucket, org=self.org, record=point)
            logger.debug(f"Progress updated: task={task_id}, status={status}, progress={progress}")
        except Exception as e:
            logger.error(f"Failed to write progress: {e}")

    def write_candidate(self, task_id: str, telescope_id: str, source_name: str,
                       period: float, dm: float, snr: float, width: float, chisq: float):
        point = Point("pulsar_candidate") \
            .tag("task_id", task_id) \
            .tag("telescope_id", telescope_id) \
            .tag("source_name", source_name) \
            .field("period_ms", period) \
            .field("dm_pccm3", dm) \
            .field("snr", snr) \
            .field("width_ms", width) \
            .field("chisq", chisq)

        try:
            self.write_api.write(bucket=self.bucket, org=self.org, record=point)
            logger.info(f"Candidate written: task={task_id}, DM={dm:.1f}, P={period:.2f}ms, SNR={snr:.1f}")
        except Exception as e:
            logger.error(f"Failed to write candidate: {e}")

    def write_features(self, task_id: str, telescope_id: str, features: Dict[str, float]):
        point = Point("signal_features") \
            .tag("task_id", task_id) \
            .tag("telescope_id", telescope_id)

        for key, value in features.items():
            point = point.field(key, value)

        try:
            self.write_api.write(bucket=self.bucket, org=self.org, record=point)
            logger.debug(f"Features written: task={task_id}")
        except Exception as e:
            logger.error(f"Failed to write features: {e}")

    def close(self):
        self.client.close()
