#!/bin/bash

# IoT Chicken Farm MQTT Setup Script
# This script helps set up a local MQTT broker for testing

echo "IoT Chicken Farm - MQTT Setup"
echo "=============================="

# Check if mosquitto is installed
if ! command -v mosquitto &> /dev/null; then
    echo "Mosquitto MQTT broker not found."
    echo "Installing mosquitto..."

    # For macOS with Homebrew
    if command -v brew &> /dev/null; then
        brew install mosquitto
    else
        echo "Please install mosquitto manually:"
        echo "  macOS: brew install mosquitto"
        echo "  Ubuntu/Debian: sudo apt install mosquitto"
        echo "  CentOS/RHEL: sudo yum install mosquitto"
        exit 1
    fi
fi

echo "Starting Mosquitto MQTT broker..."
echo "Broker will run on localhost:1883"
echo "Press Ctrl+C to stop the broker"
echo ""

# Start mosquitto broker
mosquitto -v