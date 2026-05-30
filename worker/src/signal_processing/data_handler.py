import numpy as np
from typing import Tuple, Optional
import logging

logger = logging.getLogger(__name__)


def generate_simulated_data(
    n_channels: int,
    n_samples: int,
    center_freq_mhz: float,
    bandwidth_mhz: float,
    sampling_time_ms: float,
    inject_pulsar: bool = True,
    pulsar_period_ms: float = 100.0,
    pulsar_dm: float = 50.0,
    pulsar_snr: float = 8.0
) -> Tuple[np.ndarray, np.ndarray]:
    freq_low = center_freq_mhz - bandwidth_mhz / 2
    freq_high = center_freq_mhz + bandwidth_mhz / 2
    frequencies = np.linspace(freq_high, freq_low, n_channels)

    data = np.random.normal(0, 1, (n_channels, n_samples))

    if inject_pulsar:
        ts = sampling_time_ms / 1000.0
        period_samples = int(pulsar_period_ms / (sampling_time_ms))

        for i, freq in enumerate(frequencies):
            delay = 4.148808e3 * pulsar_dm * (1.0 / (freq ** 2) - 1.0 / (freq_high ** 2))
            delay_samples = int(round(delay / ts))

            pulse_profile = np.zeros(period_samples)
            pulse_width = int(period_samples * 0.1)
            pulse_profile[:pulse_width] = pulsar_snr

            n_pulses = n_samples // period_samples
            pulse_train = np.tile(pulse_profile, n_pulses)
            if len(pulse_train) < n_samples:
                pulse_train = np.concatenate([pulse_train, np.zeros(n_samples - len(pulse_train))])

            if delay_samples > 0:
                if delay_samples < n_samples:
                    pulse_train = np.roll(pulse_train, delay_samples)

            data[i, :] += pulse_train

    return frequencies, data


def load_fits_data(fits_bytes: bytes) -> Tuple[np.ndarray, np.ndarray, float, float]:
    try:
        from astropy.io import fits
        with fits.open(io.BytesIO(fits_bytes)) as hdul:
            data = hdul[0].data.astype(np.float64)
            header = hdul[0].header

            n_channels = header.get('NAXIS1', 1)
            center_freq = header.get('FREQ', 1400.0)
            bandwidth = header.get('BW', 200.0)
            sampling_time = header.get('TSAMP', 1.0) * 1000.0

            freq_low = center_freq - bandwidth / 2
            freq_high = center_freq + bandwidth / 2
            frequencies = np.linspace(freq_high, freq_low, n_channels)

            return frequencies, data, center_freq, sampling_time
    except Exception as e:
        logger.warning(f"FITS parsing failed, using simulated data: {e}")
        return None, None, None, None


def normalize_data(data: np.ndarray) -> np.ndarray:
    mean = np.mean(data)
    std = np.std(data)
    if std == 0:
        return data - mean
    return (data - mean) / std


def remove_baseline(data: np.ndarray, window_size: int = 100) -> np.ndarray:
    from scipy.ndimage import uniform_filter1d
    baseline = uniform_filter1d(data, size=window_size, mode='nearest')
    return data - baseline


def zap_rfi(data: np.ndarray, threshold: float = 5.0) -> np.ndarray:
    cleaned = data.copy()
    for i in range(data.shape[0]):
        channel_mean = np.mean(data[i, :])
        channel_std = np.std(data[i, :])
        mask = np.abs(data[i, :] - channel_mean) > threshold * channel_std
        cleaned[i, mask] = channel_mean
    return cleaned


import io
