import json
import time
import random
from confluent_kafka import Producer

# Configuration
conf = {
    'bootstrap.servers': 'localhost:9094', # Note: 9094 is our EXTERNAL port
    'client.id': 'python-producer'
}

# Create Producer instance
producer = Producer(conf)

# Callback to check if delivery was successful
def delivery_callback(err, msg):
    if err:
        print(f'ERROR: Message failed delivery: {err}')
    else:
        print(f"Produced event to topic '{msg.topic()}': key = {msg.key().decode('utf-8')} value = {msg.value().decode('utf-8')}")

# Topic name
topic = 'user_activity'

print("Starting producer. Press Ctrl+C to stop.")

try:
    while True:
        # Create dummy data
        data = {
            'user_id': random.randint(1, 100),
            'action': random.choice(['click', 'view', 'purchase', 'login']),
            'timestamp': time.time()
        }
        
        # Convert to JSON string
        value = json.dumps(data)
        key = str(data['user_id'])

        # Send message
        producer.produce(
            topic, 
            key=key.encode('utf-8'), 
            value=value.encode('utf-8'), 
            callback=delivery_callback
        )
        
        # Trigger any available delivery report callbacks from previous produce() calls
        producer.poll(0)
        
        # Sleep to simulate real-time data
        time.sleep(1)

except KeyboardInterrupt:
    print("Aborted by user")

finally:
    # Wait for all messages in the Producer queue to be delivered
    producer.flush()