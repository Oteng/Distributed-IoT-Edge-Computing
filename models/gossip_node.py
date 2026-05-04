import random
import time
import threading
import json
from datetime import datetime, timedelta
from gossip_state import GossipState
from mqtt_client import IoTMQTTClient
from collections import defaultdict

class GossipNode:
    """A node participating in the gossip protocol"""

    def __init__(self, node_id, broker="localhost", port=1883, gossip_interval=5.0, heartbeat_interval=3.0, heartbeat_timeout=10.0):
        self.node_id = node_id
        self.gossip_interval = gossip_interval  # seconds between gossip rounds
        self.heartbeat_interval = heartbeat_interval
        self.heartbeat_timeout = heartbeat_timeout
        self.peers = []  # List of other node IDs
        self.state = GossipState(node_id)
        self.running = False
        self.gossip_thread = None
        self.heartbeat_thread = None
        self.liveness_lock = threading.Lock()

        # MQTT setup
        self.mqtt = IoTMQTTClient(broker=broker, port=port, client_id=f"gossip-{node_id}")
        self.mqtt.client.on_message = self.on_mqtt_message

        # Gossip protocol state
        self.last_gossip_time = {}
        self.gossip_history = defaultdict(list)  # Track recent gossips to avoid loops
        self.peer_last_seen = {}
        self.dead_peers = set()

    def add_peer(self, peer_id):
        """Add another node as a peer"""
        if peer_id not in self.peers and peer_id != self.node_id:
            self.peers.append(peer_id)
            self.last_gossip_time[peer_id] = datetime.min
            self.peer_last_seen[peer_id] = datetime.now()
            print(f"Node {self.node_id}: Added peer {peer_id}")

    def start(self):
        """Start the gossip protocol"""
        if not self.mqtt.connect():
            print(f"Node {self.node_id}: Failed to connect to MQTT broker")
            return False

        # Subscribe to gossip topics and heartbeats
        gossip_topic = f"iot/gossip/{self.node_id}"
        self.mqtt.client.subscribe(gossip_topic, qos=1)
        self.mqtt.client.subscribe("iot/gossip/heartbeat", qos=1)
        print(f"Node {self.node_id}: Subscribed to {gossip_topic} and heartbeat topic")

        self.running = True
        self.gossip_thread = threading.Thread(target=self._gossip_loop)
        self.gossip_thread.daemon = True
        self.gossip_thread.start()

        self.heartbeat_thread = threading.Thread(target=self._heartbeat_loop)
        self.heartbeat_thread.daemon = True
        self.heartbeat_thread.start()

        print(f"Node {self.node_id}: Gossip protocol started")
        return True

    def stop(self):
        """Stop the gossip protocol"""
        self.running = False
        if self.gossip_thread:
            self.gossip_thread.join(timeout=5.0)
        if self.heartbeat_thread:
            self.heartbeat_thread.join(timeout=5.0)
        self.mqtt.disconnect()
        print(f"Node {self.node_id}: Gossip protocol stopped")

    def _gossip_loop(self):
        """Main gossip loop"""
        while self.running:
            try:
                self._perform_gossip()
                time.sleep(self.gossip_interval)
            except Exception as e:
                print(f"Node {self.node_id}: Error in gossip loop: {e}")
                time.sleep(1)

    def _heartbeat_loop(self):
        """Publish heartbeats and check peer liveness"""
        while self.running:
            try:
                self._send_heartbeat()
                self._check_peer_liveness()
                time.sleep(self.heartbeat_interval)
            except Exception as e:
                print(f"Node {self.node_id}: Error in heartbeat loop: {e}")
                time.sleep(1)

    def _perform_gossip(self):
        """Perform one round of gossip"""
        if not self.peers:
            return

        # Select a random peer to gossip with
        target_peer = random.choice(self.peers)

        # Check if we gossiped recently with this peer
        if datetime.now() - self.last_gossip_time[target_peer] < timedelta(seconds=self.gossip_interval / 2):
            return  # Too soon to gossip again

        print(f"Node {self.node_id}: Initiating gossip with {target_peer}")

        # Send our state to the peer
        self._send_gossip_message(target_peer)

        self.last_gossip_time[target_peer] = datetime.now()

    def _send_gossip_message(self, target_peer):
        """Send gossip message to target peer"""
        message = {
            'from_node': self.node_id,
            'to_node': target_peer,
            'type': 'gossip_digest',
            'state': self.state.to_dict(),
            'timestamp': datetime.now().isoformat()
        }

        topic = f"iot/gossip/{target_peer}"
        payload = json.dumps(message)

        try:
            result = self.mqtt.client.publish(topic, payload, qos=1)
            result.wait_for_publish()
            print(f"Node {self.node_id}: Sent gossip digest to {target_peer}")
        except Exception as e:
            print(f"Node {self.node_id}: Failed to send gossip to {target_peer}: {e}")

    def on_mqtt_message(self, client, userdata, msg):
        """Handle incoming MQTT messages"""
        try:
            payload = json.loads(msg.payload.decode())
            msg_type = payload.get('type')

            if msg_type == 'gossip_digest':
                self._handle_gossip_digest(payload)
            elif msg_type == 'gossip_response':
                self._handle_gossip_response(payload)
            elif msg_type == 'heartbeat':
                self._handle_heartbeat(payload)

        except json.JSONDecodeError:
            print(f"Node {self.node_id}: Received invalid JSON message")
        except Exception as e:
            print(f"Node {self.node_id}: Error handling message: {e}")

    def _handle_gossip_digest(self, payload):
        """Handle incoming gossip digest"""
        from_node = payload['from_node']
        sender_state = GossipState.from_dict(payload['state'])

        print(f"Node {self.node_id}: Received gossip digest from {from_node} (version {sender_state.version})")

        # Compare versions and decide what to do
        if sender_state.version > self.state.version:
            print(f"Node {self.node_id}: Remote state is newer, requesting full sync")
            self._request_full_sync(from_node)
        elif sender_state.version < self.state.version:
            print(f"Node {self.node_id}: Local state is newer, sending update")
            self._send_state_update(from_node)
        else:
            print(f"Node {self.node_id}: States are in sync")
            # Still merge in case of missing data
            self.state.merge(sender_state)

    def _request_full_sync(self, from_node):
        """Request full state synchronization"""
        message = {
            'from_node': self.node_id,
            'to_node': from_node,
            'type': 'gossip_sync_request',
            'timestamp': datetime.now().isoformat()
        }

        topic = f"iot/gossip/{from_node}"
        payload = json.dumps(message)

        try:
            result = self.mqtt.client.publish(topic, payload, qos=1)
            result.wait_for_publish()
            print(f"Node {self.node_id}: Requested full sync from {from_node}")
        except Exception as e:
            print(f"Node {self.node_id}: Failed to request sync: {e}")

    def _send_state_update(self, to_node):
        """Send state update to another node"""
        message = {
            'from_node': self.node_id,
            'to_node': to_node,
            'type': 'gossip_response',
            'state': self.state.to_dict(),
            'timestamp': datetime.now().isoformat()
        }

        topic = f"iot/gossip/{to_node}"
        payload = json.dumps(message)

        try:
            result = self.mqtt.client.publish(topic, payload, qos=1)
            result.wait_for_publish()
            print(f"Node {self.node_id}: Sent state update to {to_node}")
        except Exception as e:
            print(f"Node {self.node_id}: Failed to send state update: {e}")

    def _send_heartbeat(self):
        """Publish a heartbeat message to the network"""
        heartbeat = {
            'from_node': self.node_id,
            'type': 'heartbeat',
            'timestamp': datetime.now().isoformat()
        }

        topic = "iot/gossip/heartbeat"
        payload = json.dumps(heartbeat)

        try:
            result = self.mqtt.client.publish(topic, payload, qos=1)
            result.wait_for_publish()
            print(f"Node {self.node_id}: Sent heartbeat")
        except Exception as e:
            print(f"Node {self.node_id}: Failed to send heartbeat: {e}")

    def _handle_heartbeat(self, payload):
        """Process received heartbeat messages"""
        from_node = payload.get('from_node')
        if from_node == self.node_id:
            return

        with self.liveness_lock:
            self.peer_last_seen[from_node] = datetime.now()
            if from_node in self.dead_peers:
                self.dead_peers.remove(from_node)
                print(f"Node {self.node_id}: Peer {from_node} is alive again")
            else:
                print(f"Node {self.node_id}: Heartbeat received from {from_node}")

    def _check_peer_liveness(self):
        """Check whether peers have failed to send heartbeats"""
        now = datetime.now()
        with self.liveness_lock:
            for peer_id in self.peers:
                last_seen = self.peer_last_seen.get(peer_id, datetime.min)
                if now - last_seen > timedelta(seconds=self.heartbeat_timeout):
                    if peer_id not in self.dead_peers:
                        self.dead_peers.add(peer_id)
                        print(f"Node {self.node_id}: Peer {peer_id} marked DEAD")
                else:
                    if peer_id in self.dead_peers:
                        self.dead_peers.remove(peer_id)
                        print(f"Node {self.node_id}: Peer {peer_id} marked ALIVE")

    def get_peer_status(self):
        """Return alive/dead status for all peers"""
        with self.liveness_lock:
            statuses = {}
            now = datetime.now()
            for peer_id in self.peers:
                last_seen = self.peer_last_seen.get(peer_id, datetime.min)
                alive = now - last_seen <= timedelta(seconds=self.heartbeat_timeout)
                statuses[peer_id] = 'alive' if alive else 'dead'
            return statuses

    def get_alive_peers(self):
        """Return list of peers currently marked alive"""
        return [peer for peer, status in self.get_peer_status().items() if status == 'alive']

    def get_dead_peers(self):
        """Return list of peers currently marked dead"""
        return [peer for peer, status in self.get_peer_status().items() if status == 'dead']

    def update_cluster(self, cluster_data):
        """Update local state with new cluster detection"""
        self.state.update_cluster(cluster_data)
        print(f"Node {self.node_id}: Added cluster, version now {self.state.version}")

    def update_system_status(self, status_data):
        """Update local system status"""
        self.state.update_system_status(status_data)
        print(f"Node {self.node_id}: Updated system status, version now {self.state.version}")

    def get_state_summary(self):
        """Get summary of current state"""
        return self.state.get_summary()

    def get_full_state(self):
        """Get full state for debugging"""
        return self.state.to_dict()