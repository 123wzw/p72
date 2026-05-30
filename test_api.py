#!/usr/bin/env python3
import requests
import json
import time
import io
from datetime import datetime, timezone

BASE_URL = "http://localhost:8000/api/v1"


def submit_task(telescope_id="FAST-01", source_name="Test_Source", use_simulated=True, fits_file_path=None):
    if use_simulated or fits_file_path is None:
        payload = {
            "telescope_id": telescope_id,
            "source_name": source_name,
            "observation_time": datetime.now(timezone.utc).isoformat(),
            "frequency_mhz": 1400.0,
            "bandwidth_mhz": 200.0,
            "num_channels": 256,
            "sampling_time_ms": 1.0,
            "duration_sec": 10.0
        }

        response = requests.post(f"{BASE_URL}/tasks", json=payload)
        print(f"Submit task status: {response.status_code}")
        if response.status_code == 202:
            data = response.json()
            print(f"Task ID: {data['task_id']}")
            print(f"Status: {data['status']}")
            return data['task_id']
        else:
            print(f"Error: {response.text}")
            return None
    else:
        metadata = {
            "telescope_id": telescope_id,
            "source_name": source_name,
            "observation_time": datetime.now(timezone.utc).isoformat(),
            "frequency_mhz": 1400.0,
            "bandwidth_mhz": 200.0,
            "num_channels": 1024,
            "sampling_time_ms": 1.0,
            "duration_sec": 60.0
        }

        with open(fits_file_path, 'rb') as f:
            files = {'fits_file': ('observation.fits', f, 'application/fits')}
            data = {'metadata': json.dumps(metadata)}

            response = requests.post(f"{BASE_URL}/tasks", files=files, data=data)
            print(f"Submit task with FITS status: {response.status_code}")
            if response.status_code == 202:
                result = response.json()
                print(f"Task ID: {result['task_id']}")
                print(f"Status: {result['status']}")
                return result['task_id']
            else:
                print(f"Error: {response.text}")
                return None


def get_task_progress(task_id):
    response = requests.get(f"{BASE_URL}/tasks/{task_id}/progress")
    if response.status_code == 200:
        data = response.json()
        print(f"\rProgress: {data['progress']*100:.0f}% - Status: {data['status']} - {data.get('message', '')}", end='')
        return data
    return None


def get_task_result(task_id):
    response = requests.get(f"{BASE_URL}/tasks/{task_id}/result")
    if response.status_code == 200:
        data = response.json()
        print(f"\n\n=== Task Result ===")
        print(f"Status: {data['status']}")
        print(f"Candidates found: {len(data.get('candidates', []))}")
        for i, cand in enumerate(data.get('candidates', [])):
            print(f"\n  Candidate {i+1}:")
            print(f"    Period: {cand['period_ms']:.2f} ms")
            print(f"    DM: {cand['dm_pccm3']:.2f} pc cm^-3")
            print(f"    SNR: {cand['snr']:.2f}")
            print(f"    Width: {cand['width_ms']:.2f} ms")
        print(f"\nFeatures: {json.dumps(data.get('features', {}), indent=4)}")
        return data
    else:
        print(f"\nResult not ready yet: {response.status_code}")
        return None


def list_tasks():
    response = requests.get(f"{BASE_URL}/tasks")
    if response.status_code == 200:
        data = response.json()
        print(f"\nTotal tasks: {data['count']}")
        for task in data['tasks']:
            print(f"  {task['task_id']} - {task['source_name']} - {task['status']}")


def get_download_url(task_id, file_type="plot"):
    response = requests.get(f"{BASE_URL}/tasks/{task_id}/download/{file_type}")
    if response.status_code == 200:
        data = response.json()
        print(f"\nDownload URL ({file_type}): {data['download_url']}")
        return data['download_url']
    return None


def main():
    import sys
    fits_file = sys.argv[1] if len(sys.argv) > 1 else None

    print("=" * 60)
    print("Pulsar Signal Processing - API Test")
    print("=" * 60)

    print("\n1. Health check...")
    try:
        response = requests.get(f"{BASE_URL}/health")
        print(f"   Health: {response.json()}")
    except:
        print("   Failed to connect to API. Is the service running?")
        return

    print("\n2. Submitting test task...")
    if fits_file:
        print(f"   Using real FITS file: {fits_file}")
        task_id = submit_task("Parkes-01", "J0534+2200_Crab", use_simulated=False, fits_file_path=fits_file)
    else:
        print("   Using simulated data mode")
        task_id = submit_task("FAST-Test", "J0534+2200_Crab")

    if not task_id:
        return

    print(f"\n   You can query progress manually:")
    print(f"   curl {BASE_URL}/tasks/{task_id}/progress")

    print("\n3. Waiting for processing... (Ctrl+C to skip)")
    max_wait = 300
    start_time = time.time()
    try:
        while time.time() - start_time < max_wait:
            progress = get_task_progress(task_id)
            if progress and progress['status'] in ['completed', 'failed']:
                break
            time.sleep(2)
    except KeyboardInterrupt:
        print("\n   Polling stopped by user")

    print("\n\n4. Fetching results...")
    result = get_task_result(task_id)

    if result and result['status'] == 'completed':
        print("\n5. Getting download URLs...")
        get_download_url(task_id, "plot")
        get_download_url(task_id, "result")
        get_download_url(task_id, "fits")

    print("\n6. Listing all tasks...")
    list_tasks()

    print("\n7. Testing ATNF catalog stats...")
    try:
        response = requests.get(f"{BASE_URL}/catalog/stats")
        stats = response.json()
        print(f"   Catalog size: {stats['atnf_catalog_size']} pulsars")
        print(f"   Period range: {stats['period_range_ms']['min']:.2f} - {stats['period_range_ms']['max']:.2f} ms")
        print(f"   DM range: {stats['dm_range_pccm3']['min']:.2f} - {stats['dm_range_pccm3']['max']:.2f} pc/cm³")
    except Exception as e:
        print(f"   Failed to get catalog stats: {e}")

    print("\n8. Testing refine candidates API...")
    if result and result['status'] == 'completed' and task_id:
        try:
            refine_payload = {
                "period_min": 10.0,
                "period_max": 500.0,
                "dm_min": 10.0,
                "dm_max": 200.0,
                "snr_threshold": 5.0
            }
            response = requests.post(f"{BASE_URL}/tasks/{task_id}/refine", json=refine_payload)
            if response.status_code == 200:
                refined = response.json()
                matched = refined.get('matched_candidates', [])
                known = sum(1 for c in matched if c.get('is_known'))
                new = len(matched) - known
                print(f"   Refined candidates: {len(matched)} total, {known} known, {new} new")
                for c in matched[:3]:
                    status = "✓ Known" if c.get('is_known') else "★ New"
                    print(f"     {status}: P={c['period_ms']:.2f}ms, DM={c['dm_pccm3']:.1f}, SNR={c['snr']:.1f}")
            else:
                print(f"   Refine failed: {response.status_code}")
        except Exception as e:
            print(f"   Refine error: {e}")

    print(f"\n9. Interactive UI available at:")
    print(f"   http://localhost:8000/")

    print("\n" + "=" * 60)
    print("Test completed!")
    print("=" * 60)


if __name__ == "__main__":
    main()
