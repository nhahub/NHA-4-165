import json
import time
import random
import requests
from datetime import datetime

from kafka import KafkaProducer
from kafka.errors import KafkaError

# Config
KAFKA_SERVER = "kafka:9092"
TOPIC = "air_quality_raw"
STATION_ID = 4039  # PARIS 18eme
STATION_NAME = "PARIS_18EME_OPENAQ"
API_KEY = "2e52ccc9702fe9755f4f023580cc68f48111180e64de266e6027d7fbb3c02464"

print(f"Connecting to Kafka broker at {KAFKA_SERVER}...")

def connect_producer():
    while True:
        try:
            kafka_producer = KafkaProducer(
                bootstrap_servers=KAFKA_SERVER,
                value_serializer=lambda v: json.dumps(v).encode("utf-8")
            )
            print("Connected to Kafka successfully.")
            return kafka_producer
        except KafkaError as e:
            print(f"Kafka not ready yet: {e}. Retrying in 5 seconds...")
            time.sleep(5)


producer = connect_producer()

def fetch_openaq_data():
    headers = {"X-API-Key": API_KEY}
    url = f"https://api.openaq.org/v3/locations/{STATION_ID}/sensors"
    try:
        response = requests.get(url, headers=headers)
        response.raise_for_status()
        data = response.json()
        
        pm25 = None
        pm10 = None
        no2 = None
        
        for sensor in data.get("results", []):
            param = sensor.get("parameter", {}).get("name")
            val = sensor.get("latest", {}).get("value")
            if param == "pm25": pm25 = val
            elif param == "pm10": pm10 = val
            elif param == "no2": no2 = val
            
        return {
            "pm25": pm25 if pm25 is not None else 15.0,
            "pm10": pm10 if pm10 is not None else 25.0,
            "temperature": 22.5  # OpenAQ rarely provides temperature
        }
    except Exception as e:
        print(f"API Error: {e}")
        return None

last_fetch_time = 0
current_base_data = {"pm25": 15.0, "pm10": 25.0, "temperature": 22.5}

while True:
    try:
        now = time.time()
        # Fetch actual data every 10 minutes (OpenAQ updates hourly usually)
        if now - last_fetch_time > 600:
            print("Fetching latest data from OpenAQ API...")
            api_data = fetch_openaq_data()
            if api_data:
                current_base_data = api_data
                print(f"Updated base data from API: {current_base_data}")
            last_fetch_time = now

        # Add a tiny bit of random jitter so the live dashboard chart looks dynamic
        # (Since real sensors fluctuate minute-by-minute but OpenAQ only updates hourly)
        jitter = lambda v: max(0.1, v + random.uniform(-1.5, 1.5))
        
        pm25 = jitter(current_base_data["pm25"])
        pm10 = jitter(current_base_data["pm10"])
        temperature = jitter(current_base_data["temperature"])

        # Occasionally spike the PM2.5 to trigger anomalies
        if random.random() < 0.05:
            pm25 = pm25 * 3.0  # Spike!

        data = {
            "station": STATION_NAME,
            "pm25": round(pm25, 2),
            "pm10": round(pm10, 2),
            "temperature": round(temperature, 2),
            "timestamp": datetime.utcnow().isoformat()
        }

        producer.send(TOPIC, value=data)
        producer.flush()

        print(f"Message Sent to {TOPIC}: {data}")

        # Send every 30 seconds
        time.sleep(30)
    except KeyboardInterrupt:
        print("Stopping producer...")
        break
    except Exception as e:
        print(f"Error: {e}")
        time.sleep(10)

producer.close()
