#!/usr/bin/env python3
"""
Simple MQTT Test Script
Tests the MQTT communication system without requiring video or large datasets
"""

import time
import json
from datetime import datetime
from mqtt_client import IoTMQTTClient

def test_mqtt_communication():
    print("Testing IoT Chicken Farm MQTT Communication")
    print("=" * 50)

    # Initialize MQTT client
    mqtt_client = IoTMQTTClient(broker="localhost", port=1883)
    if not mqtt_client.connect():
        print("❌ Failed to connect to MQTT broker")
        return False

    print("✅ Connected to MQTT broker")

    # Test 1: Publish system status
    print("\n📊 Publishing system status...")
    status_data = {
        'system_health': 'good',
        'uptime_seconds': 3600,
        'active_sensors': 4,
        'last_calibration': datetime.now().isoformat()
    }
    success = mqtt_client.publish_system_status(status_data)
    print(f"System status published: {'✅ Success' if success else '❌ Failed'}")

    # Test 2: Publish mock anomaly alert
    print("\n🚨 Publishing mock anomaly alert...")
    anomaly_data = {
        'timestamp': datetime.now().isoformat(),
        'sensor_values': {
            'humidity': 65.5,
            'co2': 850.2,
            'water_level': 72.1,
            'nh3': 25.8
        },
        'anomalies': {
            'co2': {'value': 850.2, 'error': 2.145},
            'nh3': {'value': 25.8, 'error': 3.267}
        },
        'anomaly_count': 2,
        'severity': 'high'
    }
    success = mqtt_client.publish_anomaly_alert(anomaly_data)
    print(f"Anomaly alert published: {'✅ Success' if success else '❌ Failed'}")

    # Test 3: Publish mock chicken cluster data
    print("\n🐔 Publishing mock chicken cluster data...")
    cluster_data = {
        'timestamp': datetime.now().isoformat(),
        'num_chickens': 12,
        'num_clusters': 3,
        'chicken_positions': [
            {'x': 150.5, 'y': 200.3},
            {'x': 180.2, 'y': 195.8},
            {'x': 450.1, 'y': 300.7},
            {'x': 480.9, 'y': 295.2},
            {'x': 750.3, 'y': 150.6}
        ],
        'cluster_labels': [0, 0, 1, 1, 2],
        'avg_cluster_size': 4.0
    }
    success = mqtt_client.publish_chicken_clusters(cluster_data)
    print(f"Cluster data published: {'✅ Success' if success else '❌ Failed'}")

    # Wait a moment for messages to be processed
    print("\n⏳ Waiting for message processing...")
    time.sleep(2)

    # Disconnect
    mqtt_client.disconnect()
    print("✅ Disconnected from MQTT broker")

    print("\n🎉 MQTT communication test completed!")
    print("Check the subscriber terminal for received messages.")
    return True

if __name__ == "__main__":
    test_mqtt_communication()