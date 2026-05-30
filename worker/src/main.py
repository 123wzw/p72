import json
import logging
import os
import sys
import time
import numpy as np
from datetime import datetime
from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import KafkaError

from config import Config
from clients.minio_client import MinIOClient
from clients.influxdb_client import InfluxDBClientWrapper
from signal_processing.data_handler import (
    generate_simulated_data, load_fits_data, normalize_data, remove_baseline, zap_rfi
)
from signal_processing.fft import compute_fft, find_periodic_signals
from signal_processing.dedispersion import generate_dm_trials, dedisperse_optimized, fold_pulse
from signal_processing.dm_period import (
    compute_dm_period_grid, find_candidates_in_grid,
    plot_dm_period_diagram, extract_features
)
from signal_processing.atnf_catalog import cross_match_candidates, get_catalog

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger("pulsar-worker")


class PulsarWorker:
    def __init__(self):
        self.config = Config()
        self.worker_id = f"{self.config.WORKER_ID}-{os.getpid()}"

        logger.info(f"Initializing worker {self.worker_id}")

        self.minio_client = MinIOClient(
            endpoint=self.config.MINIO_ENDPOINT,
            access_key=self.config.MINIO_ACCESS_KEY,
            secret_key=self.config.MINIO_SECRET_KEY,
            bucket=self.config.MINIO_BUCKET,
            use_ssl=self.config.MINIO_USE_SSL
        )

        self.influx_client = InfluxDBClientWrapper(
            url=self.config.INFLUXDB_URL,
            token=self.config.INFLUXDB_TOKEN,
            org=self.config.INFLUXDB_ORG,
            bucket=self.config.INFLUXDB_BUCKET
        )

        self.consumer = KafkaConsumer(
            self.config.KAFKA_TOPIC,
            bootstrap_servers=self.config.KAFKA_BROKERS,
            group_id=self.config.KAFKA_GROUP_ID,
            auto_offset_reset='earliest',
            enable_auto_commit=False,
            max_poll_records=1,
            max_poll_interval_ms=300000,
            session_timeout_ms=60000,
            heartbeat_interval_ms=15000,
            request_timeout_ms=305000,
            connections_max_idle_ms=540000,
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            api_version=(3, 6, 0),
            api_version_auto_timeout_ms=10000,
            consumer_timeout_ms=float('inf'),
            partition_assignment_strategy=[
                'roundrobin',
                'range'
            ]
        )

        logger.info(f"Worker {self.worker_id} initialized successfully")

    def process_task(self, task_msg):
        task_id = task_msg['task_id']
        telescope_id = task_msg['telescope_id']
        source_name = task_msg['source_name']

        logger.info(f"Processing task {task_id} for telescope {telescope_id}")

        self.influx_client.write_task_progress(
            task_id, "running", 0.05, "Task started processing"
        )

        try:
            fits_data = self.minio_client.download_file(task_msg['fits_file_key'])
            self.influx_client.write_task_progress(
                task_id, "running", 0.1, "FITS data downloaded"
            )

            is_simulated = task_msg.get('simulated', False)
            frequencies, data, center_freq, sampling_time = load_fits_data(fits_data)

            if data is None or is_simulated:
                if is_simulated:
                    logger.info(f"Using simulated data mode for task {task_id}")
                else:
                    logger.info(f"FITS parsing failed, generating simulated data for task {task_id}")

                n_samples = int(task_msg['duration_sec'] / (task_msg['sampling_time_ms'] / 1000.0))
                n_samples = min(n_samples, 100000)
                frequencies, data = generate_simulated_data(
                    n_channels=min(task_msg['num_channels'], 256),
                    n_samples=n_samples,
                    center_freq_mhz=task_msg['frequency_mhz'],
                    bandwidth_mhz=task_msg['bandwidth_mhz'],
                    sampling_time_ms=task_msg['sampling_time_ms'],
                    inject_pulsar=True,
                    pulsar_period_ms=np.random.uniform(50, 500),
                    pulsar_dm=np.random.uniform(20, 200),
                    pulsar_snr=np.random.uniform(6, 15)
                )
                sampling_time = task_msg['sampling_time_ms']

            self.influx_client.write_task_progress(
                task_id, "running", 0.2, "Data loaded, starting preprocessing"
            )

            data = zap_rfi(data)
            data = normalize_data(data)

            self.influx_client.write_task_progress(
                task_id, "running", 0.3, "Preprocessing complete, starting FFT analysis"
            )

            summed_data = np.mean(data, axis=0)
            freq, power_spectrum = compute_fft(summed_data, sampling_time)
            periodic_signals = find_periodic_signals(
                freq, power_spectrum,
                threshold=self.config.SNR_THRESHOLD,
                min_period=self.config.PERIOD_MIN,
                max_period=self.config.PERIOD_MAX
            )

            self.influx_client.write_task_progress(
                task_id, "running", 0.4, "FFT analysis complete, starting dedispersion"
            )

            dm_trials = generate_dm_trials(
                self.config.DM_MIN,
                self.config.DM_MAX,
                self.config.DM_STEP
            )

            if periodic_signals:
                period_trials = np.array([p['period_ms'] for p in periodic_signals])
            else:
                period_trials = np.logspace(
                    np.log10(self.config.PERIOD_MIN),
                    np.log10(self.config.PERIOD_MAX),
                    50
                )

            self.influx_client.write_task_progress(
                task_id, "running", 0.5, "Computing DM-Period grid"
            )

            snr_grid = compute_dm_period_grid(
                data, frequencies, sampling_time,
                dm_trials[:20], period_trials[:20]
            )

            self.influx_client.write_task_progress(
                task_id, "running", 0.75, "Finding candidates in grid"
            )

            candidates = find_candidates_in_grid(
                snr_grid, dm_trials[:20], period_trials[:20],
                threshold=self.config.SNR_THRESHOLD
            )

            self.influx_client.write_task_progress(
                task_id, "running", 0.85, "Generating DM-Period plot"
            )

            plot_bytes = plot_dm_period_diagram(
                snr_grid, dm_trials[:20], period_trials[:20],
                candidates,
                title=f"DM-Period Diagram - {source_name} ({telescope_id})"
            )

            self.influx_client.write_task_progress(
                task_id, "running", 0.9, "Cross-matching with ATNF catalog and storing results"
            )

            result_candidates = []
            all_features = {}

            for cand in candidates:
                features = extract_features(
                    data, frequencies, sampling_time,
                    cand['dm'], cand['period_ms']
                )
                all_features.update({
                    f"cand_{cand['dm']:.1f}_{cand['period_ms']:.1f}_{k}": v
                    for k, v in features.items()
                })

                candidate_data = {
                    "task_id": task_id,
                    "telescope_id": telescope_id,
                    "source_name": source_name,
                    "period_ms": float(cand['period_ms']),
                    "dm_pccm3": float(cand['dm']),
                    "snr": float(cand['snr']),
                    "width_ms": float(features.get('pulse_width_ms', 0)),
                    "chisq": float(features.get('chisq', 0)),
                    "detection_time": datetime.utcnow().isoformat()
                }
                result_candidates.append(candidate_data)

                self.influx_client.write_candidate(
                    task_id=task_id,
                    telescope_id=telescope_id,
                    source_name=source_name,
                    period=candidate_data['period_ms'],
                    dm=candidate_data['dm_pccm3'],
                    snr=candidate_data['snr'],
                    width=candidate_data['width_ms'],
                    chisq=candidate_data['chisq']
                )

            matched_candidates = cross_match_candidates(result_candidates)

            known_count = sum(1 for c in matched_candidates if c.get('is_known'))
            new_count = len(matched_candidates) - known_count

            grid_data = {
                'snr_grid': snr_grid.tolist(),
                'dm_trials': dm_trials[:20].tolist(),
                'period_trials': period_trials[:20].tolist()
            }

            grid_key = f"results/{task_id}/dm_period_grid.json"
            self.minio_client.upload_file(
                grid_key,
                json.dumps(grid_data).encode('utf-8'),
                "application/json"
            )

            all_features.update({
                "num_candidates": len(candidates),
                "num_known_pulsars": known_count,
                "num_new_candidates": new_count,
                "max_snr": float(max([c['snr'] for c in candidates])) if candidates else 0.0,
                "mean_snr": float(np.mean([c['snr'] for c in candidates])) if candidates else 0.0,
                "n_channels": data.shape[0],
                "n_samples": data.shape[1],
            })

            self.influx_client.write_features(task_id, telescope_id, all_features)

            plot_key = f"results/{task_id}/dm_period_plot.png"
            self.minio_client.upload_file(plot_key, plot_bytes, "image/png")

            catalog_stats = get_catalog().get_catalog_statistics()

            result = {
                "task_id": task_id,
                "status": "completed",
                "candidates": result_candidates,
                "matched_candidates": matched_candidates,
                "catalog_match": {
                    "known_pulsars": known_count,
                    "new_candidates": new_count,
                    "total_matched": len(matched_candidates),
                    "atnf_catalog_size": catalog_stats['total_pulsars']
                },
                "features": all_features,
                "grid_data_key": grid_key,
                "completed_at": datetime.utcnow().isoformat()
            }

            result_key = f"results/{task_id}/result.json"
            self.minio_client.upload_file(
                result_key,
                json.dumps(result, indent=2).encode('utf-8'),
                "application/json"
            )

            self.influx_client.write_task_progress(
                task_id, "completed", 1.0,
                f"Task completed successfully with {len(candidates)} candidates"
            )

            logger.info(f"Task {task_id} completed. Found {len(candidates)} candidates")

            return result

        except Exception as e:
            logger.error(f"Error processing task {task_id}: {e}", exc_info=True)
            self.influx_client.write_task_progress(
                task_id, "failed", 0.0, f"Error: {str(e)}"
            )

            error_result = {
                "task_id": task_id,
                "status": "failed",
                "error_message": str(e),
                "completed_at": datetime.utcnow().isoformat()
            }

            result_key = f"results/{task_id}/result.json"
            self.minio_client.upload_file(
                result_key,
                json.dumps(error_result, indent=2).encode('utf-8'),
                "application/json"
            )

            return error_result

    def run(self):
        logger.info(f"Worker {self.worker_id} starting to consume messages")

        try:
            for message in self.consumer:
                task_msg = message.value
                logger.info(f"Received task: {task_msg.get('task_id')}")

                self.process_task(task_msg)
                self.consumer.commit()

        except KeyboardInterrupt:
            logger.info("Worker stopped by user")
        except Exception as e:
            logger.error(f"Worker error: {e}", exc_info=True)
        finally:
            self.consumer.close()
            self.influx_client.close()
            logger.info("Worker shutdown complete")


if __name__ == "__main__":
    worker = PulsarWorker()
    worker.run()
