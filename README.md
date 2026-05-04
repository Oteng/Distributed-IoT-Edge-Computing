# AI-Driven Distributed IoT Monitoring System for Poultry Farms

A research project implementing a distributed IoT system for real-time monitoring of poultry farm environments. The system combines computer vision, time-series anomaly detection, MQTT messaging, and gossip protocol-based state synchronization across edge nodes simulated on Raspberry Pi 4 hardware via QEMU.

## Overview

Each edge node (Raspberry Pi 4) runs:
- **YOLOv11s** for real-time chicken detection and spatial clustering
- **Amazon Chronos-T5-Tiny** for time-series anomaly detection on environmental sensors
- A **gossip protocol** layer for distributed state synchronization with eventual consistency

Nodes communicate over MQTT and continuously exchange state via gossip to maintain a consistent view of farm conditions across the network — even under partial failures.

## System Architecture

```
[Chicken Coop A]          [Chicken Coop B]          [Chicken Coop C]
(Raspberry Pi 4)          (Raspberry Pi 4)          (Raspberry Pi 4)
  |                         |                         |
  +-> YOLO Detection        +-> YOLO Detection        +-> YOLO Detection
  +-> Anomaly Detection     +-> Anomaly Detection     +-> Anomaly Detection
  |                         |                         |
  +--------[MQTT Broker — Gossip & State Sync]--------+
                            |
               [Central Monitoring Dashboard]
```

**MQTT Topics:**

| Topic | Purpose |
|---|---|
| `iot/chicken-farm/anomalies` | Environmental anomaly alerts |
| `iot/chicken-farm/clusters` | Chicken cluster detection data |
| `iot/chicken-farm/status` | System health status |
| `iot/gossip/{node_id}` | Peer-to-peer gossip messages |
| `iot/gossip/heartbeat` | Node liveness broadcasts |

## Components

### Chicken Cluster Detection (`models/chicken_cluster_detection.py`)

Detects chickens in a video feed using [YOLOv11s](https://huggingface.co/IceKhoffi/chicken-object-detection-yolov11s) and groups them spatially with DBSCAN clustering. Results are published to MQTT in real-time.

### Sensor Anomaly Detection (`models/anomaly_detector.py`)

Processes four environmental sensors using a sliding window of historical readings fed into Amazon Chronos-T5-Tiny for zero-shot forecasting. Anomalies are flagged when the prediction error exceeds a dynamic 3σ threshold.

Sensors monitored: **Humidity (%)**, **CO₂ (ppm)**, **Water Level (%)**, **NH₃ (ppm)**

### Gossip Protocol (`models/gossip_*.py`)

Implements eventual consistency across all nodes:
- Each node gossips with a random peer every 5 seconds
- Heartbeats are broadcast every 3 seconds
- Peers not seen within 10 seconds are marked dead
- Version-based merge logic with MD5 deduplication prevents conflicting updates

### MQTT Communication (`models/mqtt_client.py`, `models/mqtt_subscriber.py`)

Wraps Paho MQTT for structured publishing and subscribing. Use `mqtt_subscriber.py` to monitor live farm data from the command line.

---

## Prerequisites

### 1. Install QEMU (for Raspberry Pi 4 simulation)

**macOS:**
```bash
brew install qemu
```

**Ubuntu/Debian:**
```bash
sudo apt update
sudo apt install qemu-system-aarch64
```

**Arch Linux:**
```bash
sudo pacman -S qemu-system-aarch64
```

### 2. Download Raspberry Pi OS (ARM64)

Download the 64-bit Raspberry Pi OS Lite image from the official site:

```
https://www.raspberrypi.com/software/operating-systems/
```

Choose **Raspberry Pi OS Lite (64-bit)**. Then extract the `.img` file and place it in the `drives/` directory:

```bash
# Extract the downloaded archive
unxz 2024-11-19-raspios-bookworm-arm64-lite.img.xz

# Copy it into the drives folder
cp 2024-11-19-raspios-bookworm-arm64-lite.img drives/node1.img
```

You will also need the Raspberry Pi 4 kernel and firmware for QEMU. These can be extracted from the image or obtained from the [RPi QEMU kernel releases](https://github.com/dhruvvyas90/qemu-rpi-kernel):

```bash
# Place the kernel in the project root
cp kernel8.img /Volumes/project/IoT/kernel8.img
```

### 3. Install MQTT Broker (Mosquitto)

**macOS:**
```bash
brew install mosquitto
```

**Ubuntu/Debian:**
```bash
sudo apt install mosquitto mosquitto-clients
```

---

## Installation

```bash
git clone <your-repo-url>
cd IoT

# Create and activate virtual environment
python -m venv venv
source venv/bin/activate       # Windows: venv\Scripts\activate

# Install Python dependencies
pip install -r models/requirements.txt
```

> A CUDA-compatible GPU is optional but recommended for faster Chronos and YOLO inference.

---

## Running the Simulation

### Start the MQTT Broker

```bash
./models/start_mqtt_broker.sh
```

### Launch a Simulated Raspberry Pi 4 Node

```bash
./start_node.sh
```

This starts a QEMU-emulated ARM64 Raspberry Pi 4 (2 GB RAM, 4 cores) with SSH forwarded to `localhost:2222`. The node boots from `drives/node1.img` using `kernel8.img`.

---

## Usage

### Chicken Detection

```bash
# Run on a video file
python models/chicken_cluster_detection.py video/your_farm_footage.mp4

# With a remote MQTT broker
python models/chicken_cluster_detection.py video/your_farm_footage.mp4 mqtt.example.com 1883
```

### Anomaly Detection

```bash
# Run on the included sample sensor data
python models/anomaly_detector.py models/sample_sensor_data.csv

# With a remote MQTT broker
python models/anomaly_detector.py models/sample_sensor_data.csv mqtt.example.com 1883
```

Results are saved to `models/anomaly_results.csv`.

### Live MQTT Monitor

```bash
python models/mqtt_subscriber.py

# With a remote broker
python models/mqtt_subscriber.py mqtt.example.com 1883
```

### Gossip Network Demo (3-Node Simulation)

```bash
python models/gossip_network.py
```

### Integration Tests

```bash
# Gossip protocol test
python models/test_gossip.py

# Gossip + real CSV sensor data
python models/test_gossip.py --with-csv

# MQTT communication test
python models/test_mqtt.py
```

---

## Sensor Data Format

```csv
timestamp,humidity,co2,water_level,nh3
2024-01-01 00:00:00,45.2,412.5,85.3,12.1
2024-01-01 00:01:00,45.5,415.2,85.1,12.3
```

A 24-hour sample dataset (1,440 records at 1-minute intervals) is included at `models/sample_sensor_data.csv`.

---

## Configuration

| Parameter | Default | Description |
|---|---|---|
| DBSCAN `eps` | `100` px | Max pixel distance for chicken clustering |
| DBSCAN `min_samples` | `2` | Min detections to form a cluster |
| Anomaly `window_size` | `50` | Historical readings used for forecasting |
| Anomaly `threshold_multiplier` | `3.0` | Std deviation multiplier for anomaly threshold |
| MQTT broker | `localhost:1883` | Default broker address |
| Gossip interval | `5 s` | How often a node gossips with a peer |
| Heartbeat interval | `3 s` | How often a node broadcasts liveness |
| Dead peer timeout | `10 s` | Time before a peer is marked dead |

---

## Project Structure

```
IoT/
├── README.md
├── start_node.sh                    # QEMU Raspberry Pi 4 launch script
├── drives/                          # Place node disk images here
├── kernel8.img                      # ARM64 kernel for QEMU (download separately)
├── video/                           # Sample poultry farm footage
└── models/
    ├── requirements.txt
    ├── start_mqtt_broker.sh
    ├── chicken_cluster_detection.py
    ├── anomaly_detector.py
    ├── mqtt_client.py
    ├── mqtt_subscriber.py
    ├── gossip_state.py
    ├── gossip_node.py
    ├── gossip_network.py
    ├── test_gossip.py
    ├── test_mqtt.py
    ├── sample_sensor_data.csv
    └── anomaly_results.csv
```

---

## Technology Stack

| Component | Technology |
|---|---|
| Object Detection | [YOLOv11s](https://huggingface.co/IceKhoffi/chicken-object-detection-yolov11s) |
| Time-Series Forecasting | [Amazon Chronos-T5-Tiny](https://huggingface.co/amazon/chronos-t5-tiny) |
| Spatial Clustering | DBSCAN (scikit-learn) |
| Messaging | MQTT via Paho + Mosquitto |
| Edge Emulation | QEMU (ARM64 / Cortex-A72) |
| Target Hardware | Raspberry Pi 4 |

---

## Troubleshooting

**MQTT connection refused** — Make sure the broker is running: `./models/start_mqtt_broker.sh`

**Model download fails** — Requires internet access. Hugging Face models are downloaded on first run (~1 GB free disk space needed).

**QEMU won't start** — Confirm `kernel8.img` is present in the project root and `drives/node1.img` exists.

**Slow inference** — A GPU is not required but significantly speeds up Chronos and YOLO. Check CUDA availability with `python -c "import torch; print(torch.cuda.is_available())"`.

---

## License

This project is released for research and educational purposes. See individual model licenses ([YOLOv11](https://github.com/ultralytics/ultralytics/blob/main/LICENSE), [Chronos](https://github.com/amazon-science/chronos-forecasting/blob/main/LICENSE)) for usage restrictions.
