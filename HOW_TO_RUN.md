# How to Run the Drone Telemetry Pipeline (macOS)

This guide walks through starting **Kafka**, **Spark Structured Streaming** (`drone_project_spark.py`), the **Drone Producer** (`drone_project.py`), and **Visualization** (`drone_project_visualization.py`) step by step on macOS.

---

## Prerequisites

Install the required tools (for example, via Homebrew on macOS):

```zsh
brew install python kafka apache-spark openjdk@21
```

* **Python 3** (3.11–3.14)
* **Apache Kafka** (KRaft mode)
* **Apache Spark** (Scala 2.13)
* **OpenJDK 21**

> **Important:** Make sure you have internet access the **first** time you run Spark so it can download the Kafka connector JAR (`org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0`). Update the Spark version suffix in `drone_project_spark.py` and the `spark-submit` command if your installed Spark version differs.

---

## Step 1: One-Time Python Environment Setup

From the repository root, create a virtual environment and install dependencies from `requirements.txt`:

```zsh
cd path/to/drone_project_COSC473
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

*(Note: `requirements.txt` uses `kafka-python-ng` instead of legacy `kafka-python` for Python 3.12+ compatibility.)*

---

## Step 2: Start the Kafka Server (Terminal 1)

Choose **either** foreground mode (recommended while testing so you can see logs) **or** background service mode:

### Option A — Run Kafka in the foreground (Terminal 1)
```zsh
kafka-server-start "$(brew --prefix)/etc/kafka/server.properties"
```
Leave this terminal open. *(Press `Ctrl+C` here later when you are completely done.)*

### Option B — Run Kafka as a background Homebrew service
```zsh
brew services start kafka
```
*(Stop it later with `brew services stop kafka`.)*

### (Optional) Ensure the `drone_telemetry` topic exists
In another terminal:
```zsh
kafka-topics --bootstrap-server localhost:9092 --create --if-not-exists --topic drone_telemetry --partitions 1 --replication-factor 1
```

---

## Step 3: Start Spark Structured Streaming FIRST (Terminal 2)

Spark defaults to `startingOffsets="latest"`, so **Spark must be running before you start the drone producer**, otherwise it will miss incoming messages.

From the repository root, clear any old checkpoint/CSV output from prior test runs, then start Spark with `spark-submit`:

```zsh
source .venv/bin/activate
rm -rf checkpoint_dir aggregated_telemetry

PYSPARK_PYTHON=.venv/bin/python spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0 \
  drone_project_spark.py
```

Wait until Spark finishes initializing and starts polling Kafka (typically a few seconds after startup logs settle).

> **Alternative:** If you prefer running `python3 drone_project_spark.py` directly instead of `spark-submit`, uncomment `pyspark` in `requirements.txt` (or run `pip install pyspark`) in `.venv` and run:
> ```zsh
> export JAVA_HOME="$(brew --prefix openjdk@21)/libexec/openjdk.jdk/Contents/Home"
> python3 drone_project_spark.py
> ```

---

## Step 4: Run the Drone Telemetry Producer (Terminal 3)

For fake-drone testing, verify `USE_FAKE = True` in `drone_project.py`. Then from the repository root, run:

```zsh
source .venv/bin/activate
python3 drone_project.py
```

* It will print `[fake] paired` and `[fake] connected`, then send **120 JSON messages** (one every `0.5` seconds for ~`60` seconds) to the `drone_telemetry` topic.
* When it finishes, it automatically closes the drone connection, flushes Kafka, and exits.

---

## Step 5: Wait for Final Batch & Stop Spark

1. After `drone_project.py` exits, **wait ~10–15 seconds** so Spark finishes writing the final 10-second windows to `aggregated_telemetry/`.
2. Confirm at least one CSV file was generated:
   ```zsh
   ls -la aggregated_telemetry/*.csv
   ```
3. Switch to **Terminal 2** (Spark) and press `Ctrl+C` to stop the streaming job.

---

## Step 6: Visualize the Aggregated Data (Terminal 3)

Once Spark is stopped, run the visualization script from the repository root:

```zsh
source .venv/bin/activate
python3 drone_project_visualization.py
```

This generates **5 charts** (Average Height, Average Battery, Average Roll, Average Pitch, Average Yaw).

---

## Switching to the Real CoDrone EDU Later

Before testing with the physical drone:
1. In `drone_project.py`, change `USE_FAKE = True` to `USE_FAKE = False`.
2. Verify `drone.pair()` vs. `drone.connect()` in `drone_project.py` with your `codrone-edu` version (official examples often use `drone.pair()` alone).
3. Verify whether `drone.get_sensor_data()[4]` returns height in **meters** or **centimeters** on the real drone—if it returns centimeters directly, remove `* 100` in `drone_project_visualization.py`.

---

## Shutting Down After Testing

* If you ran Kafka in **Terminal 1**, press `Ctrl+C` in Terminal 1.
* If you used Homebrew services, run:
  ```zsh
  brew services stop kafka
  ```
