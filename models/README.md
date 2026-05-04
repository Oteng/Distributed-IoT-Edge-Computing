# IoT Chicken Farm Monitoring System

This comprehensive IoT system provides real-time monitoring of chicken farms using computer vision and sensor data analytics. The system includes chicken detection and clustering, environmental anomaly detection, and MQTT-based communication for distributed IoT deployment.

## Components

### 1. Chicken Cluster Detection (`chicken_cluster_detection.py`)
Uses YOLOv11s model for real-time chicken detection and clustering in video feeds.

**Features:**
- Real-time chicken detection using YOLOv11s
- Clustering of detected chickens based on proximity (DBSCAN)
- Visualization with bounding boxes and cluster IDs
- MQTT publishing of detection results

**Model:** [IceKhoffi/chicken-object-detection-yolov11s](https://huggingface.co/IceKhoffi/chicken-object-detection-yolov11s)

### 2. Sensor Anomaly Detection (`anomaly_detector.py`)
Uses Chronos-T5-Tiny for multivariate time-series anomaly detection on environmental sensors.

**Features:**
- Processes Humidity, CO2, Water Level, and NH3 sensors
- Zero-shot forecasting with sliding window approach
- Dynamic threshold-based anomaly detection
- MQTT publishing of anomaly alerts

**Model:** Amazon Chronos-T5-Tiny

### 3. MQTT Communication System
Enables distributed IoT communication between nodes.

**Components:**
- `mqtt_client.py`: MQTT client for publishing sensor and detection data
- `mqtt_subscriber.py`: MQTT subscriber for receiving and processing alerts
- `start_mqtt_broker.sh`: Helper script to start local MQTT broker

**Topics:**
- `iot/chicken-farm/anomalies`: Anomaly detection alerts
- `iot/chicken-farm/clusters`: Chicken cluster detection updates
- `iot/chicken-farm/status`: System status updates

### 4. Gossip Protocol (`gossip_*.py`)
Implements eventual consistency across distributed nodes using gossip-based synchronization.

**Components:**
- `gossip_state.py`: State management with version control and conflict resolution
- `gossip_node.py`: Individual node implementation with MQTT-based communication
- `gossip_network.py`: Network coordinator for managing multiple nodes
- `test_gossip.py`: Testing and demonstration scripts

**Features:**
- Automatic peer discovery and state synchronization
- Version-based conflict resolution
- Duplicate detection and deduplication
- Configurable gossip intervals
- MQTT-based message passing

**Topics:**
- `iot/gossip/{node_id}`: Node-specific gossip messages
- `iot/gossip/heartbeat`: Node heartbeat liveness broadcasts

**Heartbeat:**
- Each node sends periodic heartbeats every 3 seconds by default
- Nodes track peers as `alive` or `dead` if no heartbeat is received within 10 seconds
- Node health can be queried via `get_peer_status()`, `get_alive_peers()`, and `get_dead_peers()`

## Installation

1. **Clone and setup environment:**
   ```bash
   cd /path/to/project
   python -m venv venv
   source venv/bin/activate  # On Windows: venv\Scripts\activate
   pip install -r requirements.txt
   ```

2. **Setup MQTT Broker:**
   ```bash
   # Install Mosquitto (MQTT broker)
   # macOS:
   brew install mosquitto

   # Ubuntu/Debian:
   sudo apt install mosquitto

   # Start broker:
   ./start_mqtt_broker.sh
   ```

## Usage

### Chicken Detection
```bash
# Basic usage
python chicken_cluster_detection.py path/to/video.mp4

# With custom MQTT broker
python chicken_cluster_detection.py video.mp4 mqtt.example.com 1883
```

### Anomaly Detection
```bash
# Basic usage
python anomaly_detector.py sensor_data.csv

# With custom MQTT broker
python anomaly_detector.py sensor_data.csv mqtt.example.com 1883
```

### Gossip Protocol
```bash
# Test gossip with 3-node network
python gossip_network.py

# Test gossip with anomaly detection
python test_gossip.py

# Test gossip with CSV data
python test_gossip.py --with-csv
```

### MQTT Subscriber (for monitoring)
```bash
# Basic usage (connects to localhost:1883)
python mqtt_subscriber.py

# With custom MQTT broker
python mqtt_subscriber.py mqtt.example.com 1883
```

## Configuration

### Clustering Parameters
- `eps=100`: Maximum pixel distance for clustering
- `min_samples=2`: Minimum detections to form a cluster

### Anomaly Detection Parameters
- `window_size=50`: Historical data points for forecasting
- `threshold_multiplier=3.0`: Standard deviation multiplier for anomaly threshold

### MQTT Configuration
- Default broker: `localhost`
- Default port: `1883`
- Topics: `iot/chicken-farm/*`

## Data Formats

### Sensor Data CSV
```csv
timestamp,humidity,co2,water_level,nh3
2024-01-01 00:00:00,45.2,412.5,85.3,12.1
2024-01-01 00:01:00,45.5,415.2,85.1,12.3
```

### MQTT Message Examples

**Anomaly Alert:**
```json
{
  "timestamp": "2024-01-01T12:00:00",
  "type": "anomaly_detection",
  "data": {
    "sensor_values": {"humidity": 45.2, "co2": 412.5, "water_level": 85.3, "nh3": 12.1},
    "anomalies": {"nh3": {"value": 12.1, "error": 1.7192}},
    "anomaly_count": 1
  }
}
```

**Cluster Detection:**
```json
{
  "timestamp": "2024-01-01T12:00:00",
  "type": "cluster_detection",
  "data": {
    "num_chickens": 15,
    "num_clusters": 3,
    "chicken_positions": [{"x": 320.5, "y": 240.8}, ...],
    "cluster_labels": [0, 0, 1, 1, 2, ...]
  }
}
```

## System Architecture

```
[Video Camera] --> [Chicken Detection] --> [MQTT] --> [Central Monitor]
[Sensor Data]  --> [Anomaly Detection] --> [MQTT] --> [Alert System]
                                      --> [MQTT] --> [Database]
                                      --> [MQTT] --> [Mobile App]
```

## Requirements

- Python 3.8+
- OpenCV-compatible camera or video files
- MQTT broker (Mosquitto recommended)
- CUDA-compatible GPU (optional, for faster inference)

## Troubleshooting

### MQTT Connection Issues
- Ensure MQTT broker is running on specified host/port
- Check firewall settings
- Verify network connectivity

### Model Download Issues
- Ensure internet connection for Hugging Face model download
- Check available disk space (>1GB)

### Performance Issues
- Reduce video resolution for faster processing
- Adjust clustering parameters based on camera distance
- Use GPU acceleration if available

## License

This project is open-source. See individual model licenses for usage restrictions.