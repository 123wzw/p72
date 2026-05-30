import numpy as np
import requests
import io
import logging
from typing import List, Dict, Optional, Tuple

logger = logging.getLogger(__name__)

ATNF_URL = "https://www.atnf.csiro.au/research/pulsar/psrcat/proc_form.php"


class PulsarCatalog:
    def __init__(self, cache_path: Optional[str] = None):
        self.pulsars: List[Dict] = []
        self.load_catalog()

    def load_catalog(self):
        try:
            self._download_atnf_catalog()
        except Exception as e:
            logger.warning(f"Failed to download ATNF catalog, using embedded catalog: {e}")
            self._load_embedded_catalog()

    def _download_atnf_catalog(self):
        params = {
            'version': '1.67',
            'startUserDefined': 'true',
            'sort_attr': 'JName',
            'finish': 'end',
            'table_type': 'plain_text',
            'param_0': 'JName',
            'param_1': 'RaJ',
            'param_2': 'DecJ',
            'param_3': 'P0',
            'param_4': 'DM',
            'param_5': 'W50',
            'param_6': 'S400',
            'param_7': 'S1400',
        }

        response = requests.get(ATNF_URL, params=params, timeout=30)
        if response.status_code == 200:
            self._parse_atnf_format(response.text)
            logger.info(f"Loaded {len(self.pulsars)} pulsars from ATNF catalog")
        else:
            raise Exception(f"ATNF download failed: {response.status_code}")

    def _parse_atnf_format(self, text: str):
        self.pulsars = []
        lines = text.strip().split('\n')

        for line in lines:
            line = line.strip()
            if not line or line.startswith('#') or line.startswith('@'):
                continue

            try:
                parts = line.split()
                if len(parts) >= 5:
                    pulsar = {
                        'name': parts[0],
                        'ra_j2000': parts[1] if len(parts) > 1 else None,
                        'dec_j2000': parts[2] if len(parts) > 2 else None,
                        'period_ms': float(parts[3]) * 1000 if len(parts) > 3 and parts[3] != '*' else None,
                        'dm': float(parts[4]) if len(parts) > 4 and parts[4] != '*' else None,
                        'w50_ms': float(parts[5]) if len(parts) > 5 and parts[5] != '*' else None,
                        's400_mjy': float(parts[6]) if len(parts) > 6 and parts[6] != '*' else None,
                        's1400_mjy': float(parts[7]) if len(parts) > 7 and parts[7] != '*' else None,
                    }

                    if pulsar['period_ms'] and pulsar['dm']:
                        self.pulsars.append(pulsar)

            except (ValueError, IndexError) as e:
                continue

        logger.info(f"Parsed {len(self.pulsars)} valid pulsars with period+DM")

    def _load_embedded_catalog(self):
        self.pulsars = [
            {'name': 'J0534+2200', 'period_ms': 33.392, 'dm': 56.78, 'ra_j2000': '05:34:31.97', 'dec_j2000': '+22:00:52.1', 's400_mjy': 650, 's1400_mjy': 1010},
            {'name': 'J0835-4510', 'period_ms': 89.331, 'dm': 67.76, 'ra_j2000': '08:35:20.70', 'dec_j2000': '-45:10:19.9', 's400_mjy': 130, 's1400_mjy': 480},
            {'name': 'J0543+2329', 'period_ms': 245.95, 'dm': 13.90, 'ra_j2000': '05:43:09.66', 'dec_j2000': '+23:29:46.0', 's400_mjy': 14, 's1400_mjy': 5},
            {'name': 'J0826+2637', 'period_ms': 544.65, 'dm': 17.55, 'ra_j2000': '08:26:45.70', 'dec_j2000': '+26:37:23.4', 's400_mjy': 14, 's1400_mjy': 2},
            {'name': 'J1939+2134', 'period_ms': 1.558, 'dm': 71.04, 'ra_j2000': '19:39:38.56', 'dec_j2000': '+21:34:59.1', 's400_mjy': 41, 's1400_mjy': 42},
            {'name': 'J2145-0750', 'period_ms': 16.052, 'dm': 9.00, 'ra_j2000': '21:45:51.30', 'dec_j2000': '-07:50:03.3', 's400_mjy': 84, 's1400_mjy': 16},
            {'name': 'J1509+5531', 'period_ms': 88.572, 'dm': 19.62, 'ra_j2000': '15:09:24.49', 'dec_j2000': '+55:31:32.7', 's400_mjy': 27, 's1400_mjy': 4},
            {'name': 'J1318-1205', 'period_ms': 27.301, 'dm': 31.91, 'ra_j2000': '13:18:58.02', 'dec_j2000': '-12:05:40.1', 's400_mjy': 58, 's1400_mjy': 10},
            {'name': 'J1136+1551', 'period_ms': 35.867, 'dm': 12.15, 'ra_j2000': '11:36:32.70', 'dec_j2000': '+15:51:08.9', 's400_mjy': 44, 's1400_mjy': 4},
            {'name': 'J0953+0755', 'period_ms': 253.06, 'dm': 27.26, 'ra_j2000': '09:53:52.50', 'dec_j2000': '+07:55:14.0', 's400_mjy': 8, 's1400_mjy': 1},
            {'name': 'J2229+6205', 'period_ms': 69.135, 'dm': 137.92, 'ra_j2000': '22:29:55.69', 'dec_j2000': '+62:05:54.2', 's400_mjy': 4.9, 's1400_mjy': 1.3},
            {'name': 'J1643-1224', 'period_ms': 4.622, 'dm': 62.42, 'ra_j2000': '16:43:38.22', 'dec_j2000': '-12:24:58.7', 's400_mjy': 52, 's1400_mjy': 15},
            {'name': 'J1835-1106', 'period_ms': 43.024, 'dm': 80.60, 'ra_j2000': '18:35:22.40', 'dec_j2000': '-11:06:01.2', 's400_mjy': 19, 's1400_mjy': 3.9},
            {'name': 'J1841-0456', 'period_ms': 415.01, 'dm': 93.72, 'ra_j2000': '18:41:31.79', 'dec_j2000': '-04:56:35.5', 's400_mjy': 52, 's1400_mjy': 12},
            {'name': 'J2022+2854', 'period_ms': 40.833, 'dm': 22.99, 'ra_j2000': '20:22:29.53', 'dec_j2000': '+28:54:06.6', 's400_mjy': 51, 's1400_mjy': 8},
            {'name': 'J0437-4715', 'period_ms': 5.757, 'dm': 2.64, 'ra_j2000': '04:37:15.90', 'dec_j2000': '-47:15:08.9', 's400_mjy': 135, 's1400_mjy': 21},
            {'name': 'J1857+0943', 'period_ms': 165.13, 'dm': 13.30, 'ra_j2000': '18:57:36.69', 'dec_j2000': '+09:43:20.9', 's400_mjy': 35, 's1400_mjy': 7},
            {'name': 'J1537+1155', 'period_ms': 26.527, 'dm': 48.92, 'ra_j2000': '15:37:09.43', 'dec_j2000': '+11:55:55.1', 's400_mjy': 40, 's1400_mjy': 7.9},
            {'name': 'J1048-5832', 'period_ms': 123.15, 'dm': 158.5, 'ra_j2000': '10:48:41.58', 'dec_j2000': '-58:32:20.3', 's400_mjy': 13, 's1400_mjy': 3},
            {'name': 'J1713+0747', 'period_ms': 4.570, 'dm': 15.99, 'ra_j2000': '17:13:49.53', 'dec_j2000': '+07:47:37.4', 's400_mjy': 16, 's1400_mjy': 2.8},
        ]
        logger.info(f"Loaded {len(self.pulsars)} pulsars from embedded catalog")

    def cross_match(
        self,
        candidates: List[Dict],
        period_tolerance_pct: float = 5.0,
        dm_tolerance_pct: float = 20.0
    ) -> List[Dict]:
        matched_results = []

        for cand in candidates:
            cand_period = cand.get('period_ms', 0)
            cand_dm = cand.get('dm_pccm3', 0)

            best_match = None
            best_distance = float('inf')

            for pulsar in self.pulsars:
                if pulsar['period_ms'] is None or pulsar['dm'] is None:
                    continue

                period_diff_pct = abs(cand_period - pulsar['period_ms']) / pulsar['period_ms'] * 100
                dm_diff_pct = abs(cand_dm - pulsar['dm']) / pulsar['dm'] * 100

                if period_diff_pct < period_tolerance_pct and dm_diff_pct < dm_tolerance_pct:
                    distance = np.sqrt(period_diff_pct ** 2 + dm_diff_pct ** 2)
                    if distance < best_distance:
                        best_distance = distance
                        best_match = pulsar

            result = {
                **cand,
                'is_known': best_match is not None,
                'matched_pulsar': best_match['name'] if best_match else None,
                'match_confidence': max(0, 100 - best_distance) if best_match else 0,
                'atnf_data': best_match,
            }
            matched_results.append(result)

        return matched_results

    def get_catalog_statistics(self) -> Dict:
        periods = [p['period_ms'] for p in self.pulsars if p['period_ms']]
        dms = [p['dm'] for p in self.pulsars if p['dm']]

        return {
            'total_pulsars': len(self.pulsars),
            'period_range_ms': {
                'min': min(periods) if periods else 0,
                'max': max(periods) if periods else 0,
                'mean': np.mean(periods) if periods else 0,
            },
            'dm_range_pccm3': {
                'min': min(dms) if dms else 0,
                'max': max(dms) if dms else 0,
                'mean': np.mean(dms) if dms else 0,
            }
        }

    def search_catalog(
        self,
        period_range: Optional[Tuple[float, float]] = None,
        dm_range: Optional[Tuple[float, float]] = None,
        min_flux_1400: Optional[float] = None
    ) -> List[Dict]:
        results = []

        for pulsar in self.pulsars:
            if period_range and pulsar['period_ms']:
                if not (period_range[0] <= pulsar['period_ms'] <= period_range[1]):
                    continue

            if dm_range and pulsar['dm']:
                if not (dm_range[0] <= pulsar['dm'] <= dm_range[1]):
                    continue

            if min_flux_1400 and pulsar.get('s1400_mjy'):
                if pulsar['s1400_mjy'] < min_flux_1400:
                    continue

            results.append(pulsar)

        return results


pulsar_catalog = None


def get_catalog() -> PulsarCatalog:
    global pulsar_catalog
    if pulsar_catalog is None:
        pulsar_catalog = PulsarCatalog()
    return pulsar_catalog


def cross_match_candidates(candidates: List[Dict]) -> List[Dict]:
    catalog = get_catalog()
    return catalog.cross_match(candidates)
