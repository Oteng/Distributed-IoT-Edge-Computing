import pandas as pd
import numpy as np
from chronos import ChronosPipeline
import torch
import sys
import warnings
import json
from datetime import datetime
from mqtt_client import IoTMQTTClient

warnings.filterwarnings("ignore")

class SensorAnomalyDetector:
    def __init__(self, model_name="amazon/chronos-t5-tiny", window_size=50, threshold_multiplier=3.0):
        self.pipeline = ChronosPipeline.from_pretrained(model_name, device_map="auto", torch_dtype=torch.bfloat16)
        self.window_size = window_size
        self.threshold_multiplier = threshold_multiplier
        self.histories = {}
        self.thresholds = {}
        
    def update_history(self, sensor_name, value):
        if sensor_name not in self.histories:
            self.histories[sensor_name] = []
        self.histories[sensor_name].append(value)
        if len(self.histories[sensor_name]) > self.window_size:
            self.histories[sensor_name].pop(0)
    
    def compute_threshold(self, sensor_name):
        if len(self.histories[sensor_name]) < 10:
            return float('inf')  # Not enough data
        
        # Use the pipeline to forecast and compute errors
        history = np.array(self.histories[sensor_name])
        errors = []
        
        for i in range(10, len(history)):
            context = torch.tensor(history[:i], dtype=torch.float32)
            forecast = self.pipeline.predict(context, 1)[0][0]  # Forecast next value
            actual = history[i]
            error = abs(float(forecast) - actual)
            errors.append(error)
        
        if errors:
            mean_error = np.mean(errors)
            std_error = np.std(errors)
            self.thresholds[sensor_name] = mean_error + self.threshold_multiplier * std_error
        else:
            self.thresholds[sensor_name] = float('inf')
    
    def detect_anomaly(self, sensor_name, value):
        self.update_history(sensor_name, value)
        
        if len(self.histories[sensor_name]) < self.window_size:
            return False, 0.0  # Not enough data
        
        if sensor_name not in self.thresholds:
            self.compute_threshold(sensor_name)
        
        # Forecast the current value based on previous
        context = torch.tensor(self.histories[sensor_name][:-1], dtype=torch.float32)  # All but last
        forecast = self.pipeline.predict(context, 1)[0][0]
        actual = value
        error = abs(float(forecast) - actual)
        
        threshold = self.thresholds.get(sensor_name, float('inf'))
        is_anomaly = error > threshold
        
        return is_anomaly, error

def main(csv_file, mqtt_broker="localhost", mqtt_port=1883):
    detector = SensorAnomalyDetector()

    # Initialize MQTT client
    mqtt_client = IoTMQTTClient(broker=mqtt_broker, port=mqtt_port)
    if not mqtt_client.connect():
        print("Warning: Could not connect to MQTT broker. Continuing without MQTT publishing.")
        mqtt_enabled = False
    else:
        mqtt_enabled = True

    sensors = ['humidity', 'co2', 'water_level', 'nh3']

    # Read CSV
    df = pd.read_csv(csv_file)
    df['timestamp'] = pd.to_datetime(df['timestamp'])
    df = df.sort_values('timestamp')

    anomalies = []
    anomaly_count = 0

    for idx, row in df.iterrows():
        timestamp = row['timestamp']
        sensor_values = {sensor: row[sensor] for sensor in sensors}

        row_anomalies = {'timestamp': timestamp.isoformat()}
        overall_anomaly = False
        anomaly_details = {}

        for sensor in sensors:
            is_anomaly, error = detector.detect_anomaly(sensor, sensor_values[sensor])
            row_anomalies[f'{sensor}_anomaly'] = is_anomaly
            row_anomalies[f'{sensor}_error'] = error
            row_anomalies[f'{sensor}_value'] = sensor_values[sensor]

            if is_anomaly:
                overall_anomaly = True
                anomaly_details[sensor] = {
                    'value': sensor_values[sensor],
                    'error': error
                }

        row_anomalies['overall_anomaly'] = overall_anomaly
        anomalies.append(row_anomalies)

        if overall_anomaly:
            anomaly_count += 1
            print(f"Anomaly detected at {timestamp}: {anomaly_details}")

            # Publish anomaly alert via MQTT
            if mqtt_enabled:
                alert_data = {
                    'timestamp': timestamp.isoformat(),
                    'sensor_values': sensor_values,
                    'anomalies': anomaly_details,
                    'anomaly_count': anomaly_count
                }
                mqtt_client.publish_anomaly_alert(alert_data)

    # Publish final summary
    if mqtt_enabled:
        summary_data = {
            'total_readings': len(anomalies),
            'total_anomalies': anomaly_count,
            'anomaly_rate': anomaly_count / len(anomalies) if anomalies else 0,
            'processing_complete': True
        }
        mqtt_client.publish_system_status(summary_data)

    # Save results
    results_df = pd.DataFrame(anomalies)
    results_df.to_csv('anomaly_results.csv', index=False)
    print(f"Anomaly detection complete. {anomaly_count} anomalies detected. Results saved to anomaly_results.csv")

    # Disconnect MQTT
    if mqtt_enabled:
        mqtt_client.disconnect()

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python anomaly_detector.py <csv_file> [mqtt_broker] [mqtt_port]")
        print("CSV should have columns: timestamp, humidity, co2, water_level, nh3")
        print("MQTT broker defaults to localhost:1883")
        sys.exit(1)

    csv_file = sys.argv[1]
    mqtt_broker = sys.argv[2] if len(sys.argv) > 2 else "localhost"
    mqtt_port = int(sys.argv[3]) if len(sys.argv) > 3 else 1883

    main(csv_file, mqtt_broker, mqtt_port)