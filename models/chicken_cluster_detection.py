import cv2
import numpy as np
from ultralytics import YOLO
from huggingface_hub import hf_hub_download
from sklearn.cluster import DBSCAN
import sys
import json
from datetime import datetime
from mqtt_client import IoTMQTTClient

def main(video_path, mqtt_broker="localhost", mqtt_port=1883):
    # Initialize MQTT client
    mqtt_client = IoTMQTTClient(broker=mqtt_broker, port=mqtt_port)
    if not mqtt_client.connect():
        print("Warning: Could not connect to MQTT broker. Continuing without MQTT publishing.")
        mqtt_enabled = False
    else:
        mqtt_enabled = True
    model_path = hf_hub_download(repo_id="IceKhoffi/chicken-object-detection-yolov11s", filename="yolov11s.pt")
    
    # Load the YOLO model
    model = YOLO(model_path)
    
    # Open the video file
    cap = cv2.VideoCapture(video_path)
    
    if not cap.isOpened():
        print("Error: Could not open video.")
        return
    
    while cap.isOpened():
        ret, frame = cap.read()
        if not ret:
            break
        
        # Perform detection
        results = model(frame)
        
        # Extract bounding boxes and centers
        boxes = results[0].boxes
        centers = []
        for box in boxes:
            x1, y1, x2, y2 = box.xyxy[0].cpu().numpy()
            center = ((x1 + x2) / 2, (y1 + y2) / 2)
            centers.append(center)
        
        if centers:
            centers = np.array(centers)
            
            # Perform clustering
            clustering = DBSCAN(eps=100, min_samples=2).fit(centers)  # eps is pixel distance
            labels = clustering.labels_
            
            # Count clusters (excluding noise, label -1)
            unique_labels = set(labels)
            if -1 in unique_labels:
                unique_labels.remove(-1)
            num_clusters = len(unique_labels)
            
            # Draw detections and clusters
            for i, box in enumerate(boxes):
                x1, y1, x2, y2 = box.xyxy[0].cpu().numpy()
                conf = box.conf[0].cpu().numpy()
                cls = box.cls[0].cpu().numpy()
                
                cluster_id = labels[i] if labels[i] != -1 else 'Noise'
                label = f'Chicken Cluster {cluster_id} {conf:.2f}'
                
                cv2.rectangle(frame, (int(x1), int(y1)), (int(x2), int(y2)), (0, 255, 0), 2)
                cv2.putText(frame, label, (int(x1), int(y1) - 10), cv2.FONT_HERSHEY_SIMPLEX, 0.5, (0, 255, 0), 2)
            
            # Display cluster count
            cv2.putText(frame, f'Clusters: {num_clusters}', (10, 30), cv2.FONT_HERSHEY_SIMPLEX, 1, (255, 0, 0), 2)

            # Publish cluster data via MQTT
            if mqtt_enabled:
                cluster_data = {
                    'timestamp': datetime.now().isoformat(),
                    'num_chickens': len(centers),
                    'num_clusters': num_clusters,
                    'chicken_positions': [{'x': float(center[0]), 'y': float(center[1])} for center in centers],
                    'cluster_labels': [int(label) for label in labels]
                }
                mqtt_client.publish_chicken_clusters(cluster_data)

        else:
            cv2.putText(frame, 'No chickens detected', (10, 30), cv2.FONT_HERSHEY_SIMPLEX, 1, (255, 0, 0), 2)

            # Publish no detection data
            if mqtt_enabled:
                cluster_data = {
                    'timestamp': datetime.now().isoformat(),
                    'num_chickens': 0,
                    'num_clusters': 0,
                    'chicken_positions': [],
                    'cluster_labels': []
                }
                mqtt_client.publish_chicken_clusters(cluster_data)
        
        # Display the frame
        cv2.imshow('Chicken Cluster Detection', frame)
        
        # Press 'q' to quit
        if cv2.waitKey(1) & 0xFF == ord('q'):
            break
    
    cap.release()
    cv2.destroyAllWindows()

    # Disconnect MQTT
    if mqtt_enabled:
        mqtt_client.disconnect()

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python chicken_cluster_detection.py <video_path> [mqtt_broker] [mqtt_port]")
        print("MQTT broker defaults to localhost:1883")
        sys.exit(1)

    video_path = sys.argv[1]
    mqtt_broker = sys.argv[2] if len(sys.argv) > 2 else "localhost"
    mqtt_port = int(sys.argv[3]) if len(sys.argv) > 3 else 1883

    main(video_path, mqtt_broker, mqtt_port)