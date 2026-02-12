import csv
import json
from google.cloud import pubsub_v1

# CONFIG
project_id = "mile3-487202"
topic_id = "labels-topic"
csv_file_path = "Labels.csv"

publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(project_id, topic_id)

with open(csv_file_path, newline='', encoding="utf-8") as csvfile:
    reader = csv.DictReader(csvfile)

    for row in reader:
        # Convert CSV row to dictionary
        record_dict = dict(row)

        # Serialize dictionary to JSON
        message_data = json.dumps(record_dict).encode("utf-8")

        # Publish message
        future = publisher.publish(topic_path, message_data)
        future.result()

print("All records published successfully.")
