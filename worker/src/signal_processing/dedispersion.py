import numpy as np
from typing import Tuple
import logging

logger = logging.getLogger(__name__)

CONSTANT_K = 4.148808e3


def compute_dispersion_delay(freq_high: float, freq_low: float, dm: float) -> float:
    return CONSTANT_K * dm * (1.0 / (freq_low ** 2) - 1.0 / (freq_high ** 2))


def dedisperse(
    data: np.ndarray,
    frequencies: np.ndarray,
    sampling_time: float,
    dm: float
) -> np.ndarray:
    n_channels, n_samples = data.shape
    dedispersed = np.zeros(n_samples, dtype=np.float64)
    freq_high = frequencies[0]
    ts = sampling_time / 1000.0

    for i in range(n_channels):
        freq = frequencies[i]
        delay = compute_dispersion_delay(freq_high, freq, dm)
        delay_samples = int(round(delay / ts))

        if delay_samples == 0:
            dedispersed += data[i, :]
        elif delay_samples > 0:
            if delay_samples < n_samples:
                dedispersed[delay_samples:] += data[i, :-delay_samples]
        else:
            delay_samples = abs(delay_samples)
            if delay_samples < n_samples:
                dedispersed[:-delay_samples] += data[i, delay_samples:]

    return dedispersed


def dedisperse_optimized(
    data: np.ndarray,
    frequencies: np.ndarray,
    sampling_time: float,
    dm: float
) -> np.ndarray:
    n_channels, n_samples = data.shape
    dedispersed = np.zeros(n_samples, dtype=np.float64)
    freq_high = frequencies[0]
    ts = sampling_time / 1000.0

    for i in range(n_channels):
        freq = frequencies[i]
        delay = CONSTANT_K * dm * (1.0 / (freq ** 2) - 1.0 / (freq_high ** 2))
        delay_samples = int(round(delay / ts))

        if delay_samples >= n_samples or delay_samples <= -n_samples:
            continue

        if delay_samples == 0:
            dedispersed += data[i, :]
        elif delay_samples > 0:
            dedispersed[delay_samples:] += data[i, :-delay_samples]
        else:
            delay_samples = abs(delay_samples)
            dedispersed[:-delay_samples] += data[i, delay_samples:]

    return dedispersed


def generate_dm_trials(
    dm_min: float,
    dm_max: float,
    dm_step: float
) -> np.ndarray:
    return np.arange(dm_min, dm_max + dm_step, dm_step)


def compute_dm_curve(
    data: np.ndarray,
    frequencies: np.ndarray,
    sampling_time: float,
    dm_trials: np.ndarray
) -> Tuple[np.ndarray, np.ndarray]:
    n_dm = len(dm_trials)
    n_samples = data.shape[1]
    dm_curves = np.zeros((n_dm, n_samples), dtype=np.float64)

    for i, dm in enumerate(dm_trials):
        dm_curves[i, :] = dedisperse_optimized(data, frequencies, sampling_time, dm)

    return dm_trials, dm_curves


def find_optimal_dm(
    data: np.ndarray,
    frequencies: np.ndarray,
    sampling_time: float,
    dm_trials: np.ndarray,
    period: float
) -> Tuple[float, float]:
    best_dm = dm_trials[0]
    best_snr = 0.0
    ts = sampling_time / 1000.0
    period_samples = int(period / ts)

    for dm in dm_trials:
        dedispersed = dedisperse_optimized(data, frequencies, sampling_time, dm)
        folded = fold_pulse(dedispersed, period_samples)
        snr = (np.max(folded) - np.mean(folded)) / np.std(folded) if np.std(folded) > 0 else 0

        if snr > best_snr:
            best_snr = snr
            best_dm = dm

    return best_dm, best_snr


def fold_pulse(time_series: np.ndarray, period_samples: int) -> np.ndarray:
    n_samples = len(time_series)
    n_folds = n_samples // period_samples
    if n_folds == 0:
        return time_series

    folded = np.zeros(period_samples, dtype=np.float64)
    for i in range(n_folds):
        folded += time_series[i * period_samples:(i + 1) * period_samples]

    return folded / n_folds
