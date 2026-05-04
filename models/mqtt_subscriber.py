import paho.mqtt.client as mqtt
import json
import sys
from datetime import datetime

class IoTMQTTSubscriber:
    def __init__(self, broker="localhost", port=1883, client_id=None):
        self.broker = broker
        self.port = port
        self.client_id = client_id or f"iot-subscriber-{int(datetime.now().timestamp())}"
        self.client = mqtt.Client(client_id=self.client_id)

        # Set up callbacks
        self.client.on_connect = self.on_connect
        self.client.on_disconnect = self.on_disconnect
        self.client.on_message = self.on_message

    def on_connect(self, client, userdata, flags, rc):
        if rc == 0:
            print(f"Connected to MQTT broker at {self.broker}:{self.port}")
            # Subscribe to all IoT chicken farm topics
            self.client.subscribe("iot/chicken-farm/#")
            print("Subscribed to iot/chicken-farm/#")
        else:
            print(f"Failed to connect to MQTT broker. Return code: {rc}")

    def on_disconnect(self, client, userdata, rc):
        print("Disconnected from MQTT broker")

    def on_message(self, client, userdata, msg):
        try:
            payload = json.loads(msg.payload.decode())
            timestamp = payload.get('timestamp', 'Unknown')
            msg_type = payload.get('type', 'Unknown')
            data = payload.get('data', {})

            print(f"\n--- MQTT Message Received ---")
            print(f"Topic: {msg.topic}")
            print(f"Type: {msg_type}")
            print(f"Timestamp: {timestamp}")

            if msg_type == "anomaly_detection":
                self.handle_anomaly_message(data)
            elif msg_type == "cluster_detection":
                self.handle_cluster_message(data)
            elif msg_type == "system_status":
                self.handle_status_message(data)
            else:
                print(f"Data: {json.dumps(data, indent=2)}")

        except json.JSONDecodeError:
            print(f"Received non-JSON message on topic {msg.topic}: {msg.payload.decode()}")
        except Exception as e:
            print(f"Error processing message: {e}")

    def handle_anomaly_message(self, data):
        print("🚨 ANOMALY DETECTED!")
        print(f"Sensor Values: {data.get('sensor_values', {})}")
        print(f"Anomalies: {data.get('anomalies', {})}")
        print(f"Anomaly Count: {data.get('anomaly_count', 0)}")

        # Here you could trigger alerts, notifications, or automated responses
        if data.get('anomalies'):
            print("⚠️  Alert: Environmental conditions require attention!")

    def handle_cluster_message(self, data):
        num_chickens = data.get('num_chickens', 0)
        num_clusters = data.get('num_clusters', 0)

        print(f"🐔 Chicken Detection Update:")
        print(f"Chickens Detected: {num_chickens}")
        print(f"Clusters Found: {num_clusters}")

        if num_chickens == 0:
            print("⚠️  Alert: No chickens detected in the monitored area!")
        elif num_clusters > 3:
            print("ℹ️  Note: Chickens are well-distributed in multiple clusters")
        elif num_clusters == 1:
            print("ℹ️  Note: Chickens are gathered in one main cluster")

    def handle_status_message(self, data):
        print("📊 System Status Update:")
        print(f"Total Readings: {data.get('total_readings', 0)}")
        print(f"Total Anomalies: {data.get('total_anomalies', 0)}")
        print(".2%")

        if data.get('processing_complete', False):
            print("✅ Anomaly detection processing completed")

    def connect(self):
        try:
            self.client.connect(self.broker, self.port, keepalive=60)
            self.client.loop_forever()
        except KeyboardInterrupt:
            print("\nShutting down subscriber...")
        except Exception as e:
            print(f"Error: {e}")
        finally:
            self.client.disconnect()

def main(broker="localhost", port=1883):
    print("IoT Chicken Farm MQTT Subscriber")
    print(f"Connecting to {broker}:{port}")
    print("Press Ctrl+C to exit\n")

    subscriber = IoTMQTTSubscriber(broker=broker, port=port)
    subscriber.connect()

if __name__ == "__main__":
    broker = sys.argv[1] if len(sys.argv) > 1 else "localhost"
    port = int(sys.argv[2]) if len(sys.argv) > 2 else 1883

    main(broker, port)