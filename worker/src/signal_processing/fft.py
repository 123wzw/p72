import numpy as np
from scipy.fft import fft, fftfreq, fftshift
from typing import Tuple, Optional
import logging

logger = logging.getLogger(__name__)


def compute_fft(time_series: np.ndarray, sampling_time: float) -> Tuple[np.ndarray, np.ndarray]:
    n_samples = len(time_series)
    freq = fftfreq(n_samples, d=sampling_time / 1000.0)
    spectrum = fft(time_series)
    power_spectrum = np.abs(spectrum) ** 2
    return freq, power_spectrum


def find_periodic_signals(
    freq: np.ndarray,
    power_spectrum: np.ndarray,
    threshold: float = 6.0,
    min_period: float = 1.0,
    max_period: float = 10000.0
) -> list:
    mean_power = np.mean(power_spectrum)
    std_power = np.std(power_spectrum)
    snr = (power_spectrum - mean_power) / std_power

    peaks = []
    for i in range(1, len(freq) // 2):
        if snr[i] > threshold:
            period = 1000.0 / abs(freq[i])
            if min_period <= period <= max_period:
                peaks.append({
                    "frequency": abs(freq[i]),
                    "period_ms": period,
                    "snr": snr[i],
                    "power": power_spectrum[i]
                })

    peaks.sort(key=lambda x: x["snr"], reverse=True)
    return peaks[:10]


def compute_bandpass_filtered_spectrum(
    time_series: np.ndarray,
    sampling_time: float,
    low_freq: float,
    high_freq: float
) -> Tuple[np.ndarray, np.ndarray]:
    freq, spectrum = compute_fft(time_series, sampling_time)
    mask = (np.abs(freq) >= low_freq) & (np.abs(freq) <= high_freq)
    filtered_spectrum = spectrum.copy()
    filtered_spectrum[~mask] = 0
    return freq, filtered_spectrum


def inverse_fft(spectrum: np.ndarray) -> np.ndarray:
    from scipy.fft import ifft
    return np.real(ifft(spectrum))


def compute_snr(signal: np.ndarray, noise_std: Optional[float] = None) -> float:
    if noise_std is None:
        noise_std = np.std(signal)
    if noise_std == 0:
        return 0.0
    return (np.max(signal) - np.mean(signal)) / noise_std
