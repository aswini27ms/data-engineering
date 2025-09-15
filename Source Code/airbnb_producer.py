from kafka import KafkaProducer
import time
import pandas as pd
import json

# Load CSV files with encoding fix
listings_df = pd.read_csv('/home/hadoop/projects/airbnb/Listings.csv', encoding='latin1')
reviews_df = pd.read_csv('/home/hadoop/projects/airbnb/Reviews.csv', encoding='latin1')

print(f"Loaded {len(listings_df)} listings and {len(reviews_df)} reviews")

# Create Kafka producer
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Stream each listing row at half-second interval
for _, row in listings_df.iterrows():
    message = row.to_dict()
    producer.send('airbnb-listings', message)
    print(f"Sent: {message}")
    # delay of half a second
    time.sleep(0.5)

# Stream each review row at half-second interval
for _, row in reviews_df.iterrows():
    message = row.to_dict()
    producer.send('airbnb-reviews', message)
    print(f"Sent: {message}")
    # delay of half a second
    time.sleep(0.5)

# call flush() forces the producer to send all messages immediately
producer.flush()
producer.close()
print("Producer finished!")
