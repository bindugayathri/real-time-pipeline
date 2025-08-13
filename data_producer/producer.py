import requests
import json
import time
from kafka import KafkaProducer

# Function to create a Kafka producer
def create_producer():
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers='localhost:9092',
                value_serializer=lambda v: json.dumps(v).encode('utf-8')
            )
            print("Kafka Producer connected successfully.")
            return producer
        except Exception as e:
            print(f"Could not connect to Kafka: {e}. Retrying in 5 seconds...")
            time.sleep(5)

# The Wikimedia stream URL
url = 'https://stream.wikimedia.org/v2/stream/recentchange'
producer = create_producer()

print("Listening to Wikimedia stream...")

# Use requests to get a streaming response
try:
    with requests.get(url, stream=True, timeout=10) as response:
        # Check if the request was successful
        response.raise_for_status()
        
        # Iterate over the lines of the response
        for line in response.iter_lines(decode_unicode=True):
            # SSE data lines start with "data: "
            if line and line.startswith('data:'):
                # Remove the "data: " prefix
                data_str = line[len('data: '):]
                
                # We only care about actual edit events
                try:
                    change = json.loads(data_str)
                    if change.get('type') == 'edit':
                        # Send the data to the 'wikipedia-edits' topic
                        producer.send('wikipedia-edits', change)
                        print(f"Sent edit for: {change.get('meta', {}).get('uri', 'N/A')}")
                except json.JSONDecodeError:
                    # Ignore lines that are not valid JSON
                    pass
except requests.exceptions.RequestException as e:
    print(f"Error connecting to stream: {e}")