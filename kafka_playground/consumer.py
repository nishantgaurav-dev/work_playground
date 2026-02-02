import json
from confluent_kafka import Consumer, KafkaError, KafkaException

# Configuration
conf = {
    'bootstrap.servers': 'localhost:9094',
    'group.id': 'python-consumer-group-1',
    'auto.offset.reset': 'earliest' # Start reading from the beginning if no offset is stored
}

# Create Consumer instance
consumer = Consumer(conf)

# Subscribe to topic
topic = 'user_activity'
consumer.subscribe([topic])

print("Starting consumer... Waiting for messages.")

try:
    while True:
        # Poll for new messages (timeout=1.0 second)
        msg = consumer.poll(timeout=1.0)

        if msg is None:
            continue
        
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                # End of partition event - not an error
                continue
            else:
                raise KafkaException(msg.error())
        
        # Process the message
        try:
            # Decode the bytes back to string, then to JSON
            value = json.loads(msg.value().decode('utf-8'))
            key = msg.key().decode('utf-8') if msg.key() else None
            
            print(f"Consumed: Key={key}, Action={value['action']}, User={value['user_id']}")
            
        except json.JSONDecodeError:
            print(f"Received non-JSON message: {msg.value()}")

except KeyboardInterrupt:
    print("Aborted by user")

finally:
    # Close down consumer to commit final offsets.
    consumer.close()