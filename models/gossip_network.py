import time
import threading
import json
import random
from datetime import datetime
from gossip_node import GossipNode
from mqtt_client import IoTMQTTClient

class GossipNetwork:
    """Manages a network of gossip nodes"""

    def __init__(self, broker="localhost", port=1883):
        self.broker = broker
        self.port = port
        self.nodes = {}
        self.running = False

    def add_node(self, node_id):
        """Add a new node to the network"""
        if node_id in self.nodes:
            print(f"Node {node_id} already exists")
            return

        node = GossipNode(node_id, self.broker, self.port)
        self.nodes[node_id] = node

        # Connect all existing nodes as peers
        for existing_id, existing_node in self.nodes.items():
            if existing_id != node_id:
                node.add_peer(existing_id)
                existing_node.add_peer(node_id)

        print(f"Added node {node_id} to gossip network")
        return node

    def start_network(self):
        """Start all nodes in the network"""
        print("Starting gossip network...")

        for node_id, node in self.nodes.items():
            if not node.start():
                print(f"Failed to start node {node_id}")
                return False

        self.running = True
        print(f"Gossip network started with {len(self.nodes)} nodes")
        return True

    def stop_network(self):
        """Stop all nodes in the network"""
        print("Stopping gossip network...")

        for node in self.nodes.values():
            node.stop()

        self.running = False
        print("Gossip network stopped")

    def simulate_activity(self, duration=30):
        """Simulate activity on the nodes to demonstrate gossip"""
        print(f"Simulating activity for {duration} seconds...")

        start_time = time.time()
        activity_count = 0

        while time.time() - start_time < duration and self.running:
            # Randomly select a node and add some activity
            node_ids = list(self.nodes.keys())
            if node_ids:
                node_id = random.choice(node_ids)
                node = self.nodes[node_id]

                # Simulate different types of activity
                activity_type = random.choice(['anomaly', 'cluster', 'status'])

                if activity_type == 'anomaly':
                    anomaly_data = {
                        'sensor': random.choice(['humidity', 'co2', 'water_level', 'nh3']),
                        'value': round(random.uniform(10, 100), 2),
                        'error': round(random.uniform(1, 5), 2),
                        'severity': random.choice(['low', 'medium', 'high'])
                    }
                    node.update_anomaly(anomaly_data)
                    print(f"📊 Node {node_id}: Detected anomaly in {anomaly_data['sensor']}")

                elif activity_type == 'cluster':
                    cluster_data = {
                        'num_chickens': random.randint(5, 20),
                        'num_clusters': random.randint(1, 5),
                        'avg_cluster_size': round(random.uniform(2, 8), 1),
                        'distribution': random.choice(['clustered', 'scattered', 'normal'])
                    }
                    node.update_cluster(cluster_data)
                    print(f"🐔 Node {node_id}: Detected {cluster_data['num_chickens']} chickens in {cluster_data['num_clusters']} clusters")

                elif activity_type == 'status':
                    status_data = {
                        'cpu_usage': round(random.uniform(10, 90), 1),
                        'memory_usage': round(random.uniform(20, 95), 1),
                        'network_status': random.choice(['good', 'fair', 'poor']),
                        'last_heartbeat': datetime.now().isoformat()
                    }
                    node.update_system_status(status_data)
                    print(f"⚙️  Node {node_id}: Updated system status")

                activity_count += 1

            # Wait before next activity
            time.sleep(random.uniform(1, 3))

        print(f"Simulation completed: {activity_count} activities generated")

    def print_network_status(self):
        """Print the current status of all nodes"""
        print("\n" + "="*60)
        print("GOSSIP NETWORK STATUS")
        print("="*60)

        for node_id, node in self.nodes.items():
            summary = node.get_state_summary()
            print(f"\nNode {node_id}:")
            print(f"  Version: {summary['version']}")
            print(f"  Anomalies: {summary['anomaly_count']}")
            print(f"  Clusters: {summary['cluster_count']}")
            print(f"  Last Updated: {summary['last_updated']}")
            print(f"  Peers: {node.peers}")
            peer_status = node.get_peer_status()
            print(f"  Peer health: {peer_status}")

    def wait_for_convergence(self, timeout=10):
        """Wait for the network to converge (all nodes have similar versions)"""
        print(f"Waiting for network convergence (timeout: {timeout}s)...")

        start_time = time.time()
        while time.time() - start_time < timeout:
            versions = [node.get_state_summary()['version'] for node in self.nodes.values()]

            # Check if all versions are close (within 2 of each other)
            if max(versions) - min(versions) <= 2:
                print("✅ Network converged!")
                return True

            time.sleep(1)

        print("⚠️  Network did not fully converge within timeout")
        return False

def demo_gossip_network():
    """Demonstrate the gossip network with three nodes"""
    print("IoT Chicken Farm - Gossip Protocol Demo")
    print("=" * 50)

    # Create network
    network = GossipNetwork()

    # Add three nodes
    node1 = network.add_node("node-1")
    node2 = network.add_node("node-2")
    node3 = network.add_node("node-3")

    # Start the network
    if not network.start_network():
        print("Failed to start network")
        return

    try:
        # Initial status
        network.print_network_status()

        # Simulate activity
        network.simulate_activity(duration=15)

        # Wait for gossip to propagate
        print("\n⏳ Allowing time for gossip propagation...")
        time.sleep(5)

        # Check convergence
        network.wait_for_convergence(timeout=10)

        # Final status
        network.print_network_status()

        # Show detailed state of one node
        print("\n" + "="*60)
        print("DETAILED STATE EXAMPLE (Node 1)")
        print("="*60)
        state = node1.get_full_state()
        print(json.dumps({
            'version': state['version'],
            'anomaly_count': len(state['anomalies']),
            'cluster_count': len(state['clusters']),
            'recent_anomalies': state['anomalies'][-3:] if state['anomalies'] else [],
            'recent_clusters': state['clusters'][-3:] if state['clusters'] else []
        }, indent=2))

    finally:
        network.stop_network()

if __name__ == "__main__":
    demo_gossip_network()
