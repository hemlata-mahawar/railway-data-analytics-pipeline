import functions_framework
from google.cloud import storage
import csv
import io

@functions_framework.cloud_event
def hello_gcs(cloud_event):
    data = cloud_event.data

    bucket_name = data["bucket"]
    file_name = data["name"]

    print(f"File received: {file_name}")

    if "station" not in file_name:
        print(f"Ignoring file that does not contain 'station': {file_name}")
        return

    if "_temporary" in file_name:
        return
    
    if not file_name.endswith(".csv"):
        print(f"Skipping non-CSV file: {file_name}")
        return
        
    # Initialize GCS client
    client = storage.Client()
    bucket = client.bucket(bucket_name)
    blob = bucket.blob(file_name)

    try:
        # Try reading file as text
        content = blob.download_as_text()
    except Exception as e:
        print(f"Skipping non-readable file: {file_name}")
        return

    # Try parsing as CSV
    try:
        reader = csv.DictReader(io.StringIO(content))
        if reader.fieldnames is None:
            print(f"Not a CSV format: {file_name}")
            return
    except Exception:
        print(f"Skipping non-CSV file: {file_name}")
        return

    # Ensure required columns exist
    if "station_name" not in reader.fieldnames or "avg_stop" not in reader.fieldnames:
        print(f"CSV does not match required schema: {file_name}")
        return

    max_avg = -1
    max_station = None

    for row in reader:
        try:
            avg_val = float(row["avg_stop"])
            if avg_val > max_avg:
                max_avg = avg_val
                max_station = row["station_name"]
        except (ValueError, KeyError):
            continue

    if max_station:
        print(f"🏆 Station with highest avg stop duration: {max_station} ({max_avg})")
    else:
        print("No valid data found in file.")