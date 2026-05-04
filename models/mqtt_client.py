import paho.mqtt.client as mqtt
import json
import time
from datetime import datetime

class IoTMQTTClient:
    def __init__(self, broker="localhost", port=1883, client_id=None):
        self.broker = broker
        self.port = port
        self.client_id = client_id or f"iot-chicken-monitor-{int(time.time())}"
        self.client = mqtt.Client(client_id=self.client_id)
        self.connected = False

        # Set up callbacks
        self.client.on_connect = self.on_connect
        self.client.on_disconnect = self.on_disconnect
        self.client.on_publish = self.on_publish

    def on_connect(self, client, userdata, flags, rc):
        if rc == 0:
            self.connected = True
            print(f"Connected to MQTT broker at {self.broker}:{self.port}")
        else:
            print(f"Failed to connect to MQTT broker. Return code: {rc}")

    def on_disconnect(self, client, userdata, rc):
        self.connected = False
        print("Disconnected from MQTT broker")

    def on_publish(self, client, userdata, mid):
        print(f"Message published (mid: {mid})")

    def connect(self):
        try:
            self.client.connect(self.broker, self.port, keepalive=60)
            self.client.loop_start()
            # Wait for connection
            time.sleep(1)
            return self.connected
        except Exception as e:
            print(f"Error connecting to MQTT broker: {e}")
            return False

    def disconnect(self):
        if self.connected:
            self.client.loop_stop()
            self.client.disconnect()

    def publish_anomaly_alert(self, sensor_data):
        """Publish anomaly detection results"""
        if not self.connected:
            print("Not connected to MQTT broker")
            return False

        topic = "iot/chicken-farm/anomalies"
        payload = {
            "timestamp": datetime.now().isoformat(),
            "type": "anomaly_detection",
            "data": sensor_data
        }

        try:
            result = self.client.publish(topic, json.dumps(payload), qos=1)
            result.wait_for_publish()
            return True
        except Exception as e:
            print(f"Error publishing anomaly alert: {e}")
            return False

    def publish_chicken_clusters(self, cluster_data):
        """Publish chicken cluster detection results"""
        if not self.connected:
            print("Not connected to MQTT broker")
            return False

        topic = "iot/chicken-farm/clusters"
        payload = {
            "timestamp": datetime.now().isoformat(),
            "type": "cluster_detection",
            "data": cluster_data
        }

        try:
            result = self.client.publish(topic, json.dumps(payload), qos=1)
            result.wait_for_publish()
            return True
        except Exception as e:
            print(f"Error publishing cluster data: {e}")
            return False

    def publish_system_status(self, status_data):
        """Publish system status updates"""
        if not self.connected:
            print("Not connected to MQTT broker")
            return False

        topic = "iot/chicken-farm/status"
        payload = {
            "timestamp": datetime.now().isoformat(),
            "type": "system_status",
            "data": status_data
        }

        try:
            result = self.client.publish(topic, json.dumps(payload), qos=1)
            result.wait_for_publish()
            return True
        except Exception as e:
            print(f"Error publishing system status: {e}")
            return False