import random
import time
import json
import threading
from datetime import datetime, timedelta
from mqtt_client import IoTMQTTClient
from collections import defaultdict
import hashlib

class GossipState:
    """Represents the state that gets synchronized between nodes"""
    def __init__(self, node_id):
        self.node_id = node_id
        self.version = 0
        self.timestamp = datetime.now()
        self.anomalies = []  # List of anomaly detections
        self.clusters = []   # List of cluster detections
        self.system_status = {}  # System health information
        self.last_updated = datetime.now()

    def to_dict(self):
        return {
            'node_id': self.node_id,
            'version': self.version,
            'timestamp': self.timestamp.isoformat(),
            'anomalies': self.anomalies,
            'clusters': self.clusters,
            'system_status': self.system_status,
            'last_updated': self.last_updated.isoformat()
        }

    @classmethod
    def from_dict(cls, data):
        state = cls(data['node_id'])
        state.version = data['version']
        state.timestamp = datetime.fromisoformat(data['timestamp'])
        state.anomalies = data['anomalies']
        state.clusters = data['clusters']
        state.system_status = data['system_status']
        state.last_updated = datetime.fromisoformat(data['last_updated'])
        return state

    def update_anomaly(self, anomaly_data):
        """Add new anomaly detection"""
        self.anomalies.append({
            'timestamp': datetime.now().isoformat(),
            'data': anomaly_data
        })
        self.version += 1
        self.last_updated = datetime.now()

    def update_cluster(self, cluster_data):
        """Add new cluster detection"""
        self.clusters.append({
            'timestamp': datetime.now().isoformat(),
            'data': cluster_data
        })
        self.version += 1
        self.last_updated = datetime.now()

    def update_system_status(self, status_data):
        """Update system status"""
        self.system_status.update(status_data)
        self.version += 1
        self.last_updated = datetime.now()

    def merge(self, other_state):
        """Merge another node's state with this one"""
        if other_state.version > self.version:
            # Other state is newer, update ours
            self.version = other_state.version
            self.timestamp = other_state.timestamp

        # Merge anomalies (avoid duplicates)
        existing_anomaly_hashes = {self._hash_anomaly(a) for a in self.anomalies}
        for anomaly in other_state.anomalies:
            if self._hash_anomaly(anomaly) not in existing_anomaly_hashes:
                self.anomalies.append(anomaly)

        # Merge clusters (avoid duplicates)
        existing_cluster_hashes = {self._hash_cluster(c) for c in self.clusters}
        for cluster in other_state.clusters:
            if self._hash_cluster(cluster) not in existing_cluster_hashes:
                self.clusters.append(cluster)

        # Merge system status
        self.system_status.update(other_state.system_status)

        self.last_updated = datetime.now()

    def _hash_anomaly(self, anomaly):
        """Create hash for anomaly deduplication"""
        return hashlib.md5(json.dumps(anomaly, sort_keys=True).encode()).hexdigest()

    def _hash_cluster(self, cluster):
        """Create hash for cluster deduplication"""
        return hashlib.md5(json.dumps(cluster, sort_keys=True).encode()).hexdigest()

    def get_summary(self):
        """Get a summary of the current state"""
        return {
            'node_id': self.node_id,
            'version': self.version,
            'anomaly_count': len(self.anomalies),
            'cluster_count': len(self.clusters),
            'last_updated': self.last_updated.isoformat()
        }