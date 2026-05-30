# 🚆 Railway Stop Duration & Station Analysis (PySpark on GCP)

## 📌 Overview
This project analyzes train stoppage patterns and station load using **PySpark on Google Cloud Platform (GCP)**. It computes stop durations, identifies busy stations, detects anomalies, and automates result processing using Cloud Functions.

---

## 🏗️ Architecture
- **Storage:** Google Cloud Storage (GCS)
- **Processing:** Dataproc (PySpark)
- **Automation:** Cloud Function (triggered on file upload)

---

## 📂 Dataset
- Input: `Train_details_22122017.csv`
- Contains:
  - Train No
  - Station Name
  - Arrival Time
  - Departure Time

---

## ⚙️ Processing Steps

### 🔹 Data Cleaning
- Removed null values
- Filtered dummy rows (`00:00:00`)
- Handled malformed timestamps
- Managed midnight crossing cases

### 🔹 Stop Duration
- Computed as:

stop_duration = departure_time - arrival_time (in minutes)


---

## 📊 Section A – Stop Duration Statistics
For each station:
- Minimum stop duration
- Maximum stop duration
- Average stop duration
- 90th percentile stop duration
- Total number of trains

👉 Identified **Top 5 busiest stations** based on train count

---

## 📈 Section B – Station Load Analysis
For each station:
- Total stop duration
- Average stop duration
- Maximum stop duration

👉 Identified **outlier stations**:

max_stop_duration > 3 × average_stop_duration


---

## ⏱️ Sliding Window Analysis
- Selected one top station
- Applied **2-hour sliding window** on arrival times
- Slide interval: 1 minute
- Found time window with **maximum train arrivals (peak congestion)**

---

## ☁️ Output
Stored in GCS:

gs://ibd-oppe01/output/station_summary/


- Final output file:
  - `part-00000-xxxx.csv`

---

## ⚡ Cloud Function
- Trigger: GCS file upload
- Trigger file: `station_summary/*.csv`
- Ignores:
  - `_temporary` files
  - `_SUCCESS`

### Function Task:
- Reads CSV
- Finds station with **highest average stop duration**
- Prints result in logs

---

## ✅ Final Result
Example:

🏆 Station with highest avg stop duration: MANDOR (47.2 minutes)


---

## 🧪 Validation
- Verified results using a standalone Python script on raw dataset
- Cross-checked with Excel

---

## 📌 Key Learnings
- PySpark transformations and aggregations
- Window functions for time-based analysis
- Handling large-scale data on GCP
- Event-driven automation using Cloud Functions

---