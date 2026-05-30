import numpy as np
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from typing import Tuple, List, Dict
import io
import logging

from .dedispersion import dedisperse_optimized, fold_pulse

logger = logging.getLogger(__name__)


def compute_dm_period_grid(
    data: np.ndarray,
    frequencies: np.ndarray,
    sampling_time: float,
    dm_trials: np.ndarray,
    period_trials: np.ndarray
) -> np.ndarray:
    n_dm = len(dm_trials)
    n_period = len(period_trials)
    ts = sampling_time / 1000.0

    snr_grid = np.zeros((n_dm, n_period), dtype=np.float64)

    for i, dm in enumerate(dm_trials):
        dedispersed = dedisperse_optimized(data, frequencies, sampling_time, dm)

        for j, period in enumerate(period_trials):
            period_samples = int(period / ts)
            if period_samples < 2 or period_samples >= len(dedispersed):
                continue

            folded = fold_pulse(dedispersed, period_samples)
            std = np.std(folded)
            if std > 0:
                snr = (np.max(folded) - np.mean(folded)) / std
                snr_grid[i, j] = snr

    return snr_grid


def find_candidates_in_grid(
    snr_grid: np.ndarray,
    dm_trials: np.ndarray,
    period_trials: np.ndarray,
    threshold: float = 6.0,
    max_candidates: int = 20
) -> List[Dict]:
    candidates = []

    for i in range(snr_grid.shape[0]):
        for j in range(snr_grid.shape[1]):
            snr = snr_grid[i, j]
            if snr > threshold:
                is_local_max = True
                for di in [-1, 0, 1]:
                    for dj in [-1, 0, 1]:
                        if di == 0 and dj == 0:
                            continue
                        ni, nj = i + di, j + dj
                        if 0 <= ni < snr_grid.shape[0] and 0 <= nj < snr_grid.shape[1]:
                            if snr_grid[ni, nj] >= snr:
                                is_local_max = False
                                break
                    if not is_local_max:
                        break

                if is_local_max:
                    candidates.append({
                        "dm": dm_trials[i],
                        "period_ms": period_trials[j],
                        "snr": snr,
                        "dm_idx": i,
                        "period_idx": j
                    })

    candidates.sort(key=lambda x: x["snr"], reverse=True)
    return candidates[:max_candidates]


def plot_dm_period_diagram(
    snr_grid: np.ndarray,
    dm_trials: np.ndarray,
    period_trials: np.ndarray,
    candidates: List[Dict] = None,
    title: str = "DM-Period Diagram"
) -> bytes:
    fig, ax = plt.subplots(figsize=(12, 8))

    extent = [period_trials[0], period_trials[-1], dm_trials[0], dm_trials[-1]]
    im = ax.imshow(
        snr_grid,
        aspect='auto',
        origin='lower',
        extent=extent,
        cmap='hot',
        interpolation='nearest'
    )

    if candidates:
        for cand in candidates[:5]:
            ax.plot(cand["period_ms"], cand["dm"], 'ko', markerfacecolor='none', markersize=10)
            ax.annotate(
                f'SNR={cand["snr"]:.1f}',
                (cand["period_ms"], cand["dm"]),
                textcoords="offset points",
                xytext=(5, 5),
                fontsize=8
            )

    ax.set_xlabel('Period (ms)')
    ax.set_ylabel('DM (pc cm$^{-3}$)')
    ax.set_title(title)
    ax.set_xscale('log')

    cbar = plt.colorbar(im, ax=ax)
    cbar.set_label('SNR')

    plt.tight_layout()

    buf = io.BytesIO()
    plt.savefig(buf, format='png', dpi=150, bbox_inches='tight')
    buf.seek(0)
    plot_bytes = buf.getvalue()
    plt.close(fig)

    return plot_bytes


def extract_features(
    data: np.ndarray,
    frequencies: np.ndarray,
    sampling_time: float,
    dm: float,
    period: float
) -> Dict[str, float]:
    ts = sampling_time / 1000.0
    dedispersed = dedisperse_optimized(data, frequencies, sampling_time, dm)
    period_samples = int(period / ts)

    if period_samples < 2 or period_samples >= len(dedispersed):
        return {}

    folded = fold_pulse(dedispersed, period_samples)

    mean_val = np.mean(folded)
    std_val = np.std(folded)
    max_val = np.max(folded)
    min_val = np.min(folded)
    peak_idx = np.argmax(folded)

    half_max = (max_val + mean_val) / 2
    above_half = folded > half_max
    width_samples = np.sum(above_half)
    width_ms = width_samples * sampling_time

    chisq = np.sum((folded - mean_val) ** 2 / std_val ** 2) if std_val > 0 else 0

    features = {
        "mean_flux": float(mean_val),
        "std_flux": float(std_val),
        "peak_flux": float(max_val),
        "min_flux": float(min_val),
        "peak_to_rms": float((max_val - mean_val) / std_val) if std_val > 0 else 0,
        "duty_cycle": float(width_samples / period_samples) if period_samples > 0 else 0,
        "pulse_width_ms": float(width_ms),
        "chisq": float(chisq),
        "reduced_chisq": float(chisq / period_samples) if period_samples > 0 else 0,
    }

    return features
