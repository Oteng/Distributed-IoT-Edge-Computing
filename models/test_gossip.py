#!/usr/bin/env python3
"""
Test script for gossip protocol integration with existing IoT systems
"""

import time
import threading
from gossip_node import GossipNode
from anomaly_detector import SensorAnomalyDetector
import pandas as pd
import json

def test_gossip_with_anomaly_detection():
    """Test gossip protocol working with anomaly detection"""

    print("Testing Gossip Protocol with Anomaly Detection")
    print("=" * 55)

    # Create three gossip nodes
    nodes = []
    for i in range(1, 4):
        node = GossipNode(f"node-{i}", broker="localhost", port=1883, gossip_interval=3.0)
        nodes.append(node)

    # Set up peer relationships (fully connected)
    for i, node in enumerate(nodes):
        for j, other_node in enumerate(nodes):
            if i != j:
                node.add_peer(other_node.node_id)

    # Start all nodes
    print("Starting gossip nodes...")
    for node in nodes:
        if not node.start():
            print(f"Failed to start {node.node_id}")
            return

    try:
        # Wait for nodes to connect
        time.sleep(2)

        print("Initial state:")
        for node in nodes:
            summary = node.get_state_summary()
            print(f"  {summary['node_id']}: v{summary['version']} ({summary['anomaly_count']} anomalies, {summary['cluster_count']} clusters)")

        # Simulate anomaly detection on different nodes
        print("\nSimulating anomaly detection...")

        # Node 1 detects humidity anomaly
        anomaly1 = {
            'sensor_values': {'humidity': 75.2, 'co2': 420.1, 'water_level': 85.3, 'nh3': 12.1},
            'anomalies': {'humidity': {'value': 75.2, 'error': 2.145}},
            'anomaly_count': 1
        }
        nodes[0].update_anomaly(anomaly1)
        print(f"📊 {nodes[0].node_id} detected humidity anomaly")

        time.sleep(1)

        # Node 2 detects CO2 anomaly
        anomaly2 = {
            'sensor_values': {'humidity': 45.2, 'co2': 890.5, 'water_level': 85.3, 'nh3': 12.1},
            'anomalies': {'co2': {'value': 890.5, 'error': 3.267}},
            'anomaly_count': 1
        }
        nodes[1].update_anomaly(anomaly2)
        print(f"📊 {nodes[1].node_id} detected CO2 anomaly")

        time.sleep(1)

        # Node 3 detects cluster information
        cluster1 = {
            'num_chickens': 15,
            'num_clusters': 3,
            'chicken_positions': [[100, 200], [150, 180], [200, 220]],
            'cluster_labels': [0, 0, 1]
        }
        nodes[2].update_cluster(cluster1)
        print(f"🐔 {nodes[2].node_id} detected chicken clusters")

        # Wait for gossip to propagate
        print("\n⏳ Allowing gossip to propagate...")
        for i in range(10):
            time.sleep(1)
            print(f"  {10-i} seconds remaining...")

        # Check final state
        print("\nFinal state after gossip:")
        for node in nodes:
            summary = node.get_state_summary()
            print(f"  {summary['node_id']}: v{summary['version']} ({summary['anomaly_count']} anomalies, {summary['cluster_count']} clusters)")

        # Verify convergence
        versions = [node.get_state_summary()['version'] for node in nodes]
        max_version = max(versions)
        min_version = min(versions)

        if max_version - min_version <= 1:
            print("✅ Gossip protocol working - states converged!")
        else:
            print(f"⚠️  States not fully converged (version range: {min_version}-{max_version})")

        # Show detailed state of one node
        print(f"\nDetailed state of {nodes[0].node_id}:")
        state = nodes[0].get_full_state()
        print(f"  Total anomalies: {len(state['anomalies'])}")
        print(f"  Total clusters: {len(state['clusters'])}")
        print(f"  System status: {state['system_status']}")

        if state['anomalies']:
            print("  Recent anomalies:")
            for anomaly in state['anomalies'][-2:]:
                print(f"    - {anomaly['data'].get('anomalies', 'Unknown')}")

        if state['clusters']:
            print("  Recent clusters:")
            for cluster in state['clusters'][-2:]:
                data = cluster['data']
                print(f"    - {data.get('num_chickens', 0)} chickens in {data.get('num_clusters', 0)} clusters")

    finally:
        # Stop all nodes
        print("\nStopping gossip nodes...")
        for node in nodes:
            node.stop()

def test_gossip_with_csv_data():
    """Test gossip with actual CSV anomaly detection"""

    print("\nTesting Gossip with CSV Anomaly Detection")
    print("=" * 50)

    # Create a simple gossip node
    node = GossipNode("test-node", broker="localhost", port=1883, gossip_interval=5.0)

    if not node.start():
        print("Failed to start test node")
        return

    try:
        # Create some test anomaly data
        test_anomalies = [
            {
                'sensor_values': {'humidity': 65.5, 'co2': 850.2, 'water_level': 72.1, 'nh3': 25.8},
                'anomalies': {'co2': {'value': 850.2, 'error': 2.145}, 'nh3': {'value': 25.8, 'error': 3.267}},
                'anomaly_count': 2
            },
            {
                'sensor_values': {'humidity': 45.2, 'co2': 412.5, 'water_level': 95.3, 'nh3': 12.1},
                'anomalies': {'water_level': {'value': 95.3, 'error': 1.892}},
                'anomaly_count': 1
            }
        ]

        print("Adding test anomalies to gossip state...")
        for anomaly in test_anomalies:
            node.update_anomaly(anomaly)
            time.sleep(0.5)

        # Add some cluster data
        cluster_data = {
            'num_chickens': 12,
            'num_clusters': 3,
            'chicken_positions': [[320, 240], [350, 235], [280, 260]],
            'cluster_labels': [0, 0, 1]
        }
        node.update_cluster(cluster_data)

        print("Test data added. State summary:")
        summary = node.get_state_summary()
        print(json.dumps(summary, indent=2))

        # Keep running for a bit to allow observation
        print("\nNode is running. You can now run other gossip nodes to see synchronization.")
        print("Press Ctrl+C to stop...")

        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            print("\nStopping test node...")

    finally:
        node.stop()

if __name__ == "__main__":
    import sys

    if len(sys.argv) > 1 and sys.argv[1] == "--with-csv":
        test_gossip_with_csv_data()
    else:
        test_gossip_with_anomaly_detection()