import json
from google.cloud import pubsub_v1

# CONFIG
project_id = "mile3-487202"
subscription_id = "labels-topic-clean-sub"

subscriber = pubsub_v1.SubscriberClient()
subscription_path = subscriber.subscription_path(project_id, subscription_id)

def callback(message):
    # Deserialize message
    record_dict = json.loads(message.data.decode("utf-8"))

    # Print dictionary values
    print(record_dict)

    message.ack()

streaming_pull_future = subscriber.subscribe(subscription_path, callback=callback)
print("Listening for messages...")

try:
    streaming_pull_future.result()
except KeyboardInterrupt:
    streaming_pull_future.cancel()
