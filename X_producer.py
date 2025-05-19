# This script simulates real-world social media activity by sending JSON-formatted tweets to Azure Event Hub.
# Ensure the 'azure-eventhub' package is installed using: pip install azure-eventhub

from azure.eventhub import EventHubProducerClient, EventData
import json
import time
import subprocess
import random
import base64

# Automatically detect the single available resource group in Azure
resource_group = subprocess.getoutput("az group list --query '[0].name' -o tsv").strip()

# Retrieve the Event Hub Namespace dynamically
eventhub_namespace = subprocess.getoutput(f"az eventhubs namespace list --resource-group {resource_group} --query '[0].name' -o tsv").strip()


# Retrieve the Event Hub Instance Name dynamically
eventhub_instance = subprocess.getoutput(f"az eventhubs eventhub list --resource-group {resource_group} --namespace-name {eventhub_namespace} --query '[0].name' -o tsv").strip()

#This matches what's given in your ARM template
eventhub_policy_name = "EventHubSharedAccessPolicy"

# Retrieve the Event Hub connection string from the authorization policy created at the Event Hub instance level
connection_string_raw = subprocess.getoutput(
    f"az eventhubs eventhub authorization-rule keys list --resource-group {resource_group} --namespace-name {eventhub_namespace} --eventhub-name {eventhub_instance} --name {eventhub_policy_name} --query primaryConnectionString -o tsv"
).strip()
connection_string = next((line for line in connection_string_raw.splitlines() if line.startswith("Endpoint=")), "")

# Validate that values were retrieved successfully
if not all([resource_group, eventhub_namespace, eventhub_instance, connection_string]):
    raise ValueError("❌ Failed to retrieve required Azure Event Hub details. Ensure your Azure CLI is logged in and configured correctly.")

# Print retrieved values (for debugging)
print(f"✅ Using Resource Group: {resource_group}")
print(f"✅ Using Event Hub Namespace: {eventhub_namespace}")
print(f"✅ Using Event Hub Instance: {eventhub_instance}")
print(f"✅ Using Event Hub Policy: {eventhub_policy_name}")
print(f"✅ Using Event Hub Connection String: {connection_string}")

# Create a producer client to send messages to the Event Hub.
producer = EventHubProducerClient.from_connection_string(connection_string, eventhub_name=eventhub_instance)

#List of 10 IT magazines will be used to randomise and vary our tweets slightly!
it_magazines = [
    "TechInsider", "CyberTimes", "DataWorld", "AI Digest", "Cloud Computing Weekly",
    "Quantum Innovations", "Machine Learning Monthly", "DevOps Spectrum", "IT Security Review", "Big Data Journal"
]

#This tweet data will be varied slightly to make it more random
tweets = [
    {"text": "Great workplace culture at the #Marketing department in AcmeCorp", "hashtag": "#Marketing", "timestamp": "2025-02-10T10:00:00Z"},
    {"text": "Struggling with outdated AcmeCorp processes in #RetailOps", "hashtag": "#RetailOps", "timestamp": "2025-02-10T10:01:00Z"},
    {"text": "Exceptional leadership in AcmeCorp #RetailOps", "hashtag": "#RetailOps", "timestamp": "2025-02-10T10:02:00Z"},
    {"text": "AcmeCorp showcases innovative ideas coming out of #Marketing", "hashtag": "#Marketing", "timestamp": "2025-02-10T10:03:00Z"},
    {"text": "Challenging times for AcmeCorp's #HR", "hashtag": "#HR", "timestamp": "2025-02-10T10:04:00Z"},
    {"text": "Teamwork makes AcmeCorp's dream work in #HR", "hashtag": "#HR", "timestamp": "2025-02-10T10:05:00Z"},
    {"text": "AcmeCorp seeing exciting new projects in #IT", "hashtag": "#IT", "timestamp": "2025-02-10T10:06:00Z"},
    {"text": "Customer service excellence in #IT @AcmeCorp", "hashtag": "#IT", "timestamp": "2025-02-10T10:07:00Z"},
    {"text": "Sustainable growth in #Logistics seen by AcmeCorp", "hashtag": "#Logistics", "timestamp": "2025-02-10T10:08:00Z"},
    {"text": "@AcmeCorp: Dynamic strategies in #Logistics", "hashtag": "#Logistics", "timestamp": "2025-02-10T10:09:00Z"},
    {"text": "@AcmeCorp: Creative marketing at its best in #HR", "hashtag": "#HR", "timestamp": "2025-02-10T10:10:00Z"},
    {"text": "Advanced analytics driving change in #RetailOps in AcmeCorp", "hashtag": "#RetailOps", "timestamp": "2025-02-10T10:11:00Z"},
    {"text": "Struggle for AcmeCorp's innovation in #R&D", "hashtag": "#R&D", "timestamp": "2025-02-10T10:12:00Z"},
    {"text": "AcmeCorp benefits from efficiency and excellence in #RetailOps", "hashtag": "#RetailOps", "timestamp": "2025-02-10T10:13:00Z"},
    {"text": "Agile practices improving outcomes in #IT at AcmeCorp", "hashtag": "#IT", "timestamp": "2025-02-10T10:14:00Z"},
    {"text": "AcmeCorp implements robust security measures in #CyberSecurity", "hashtag": "#CyberSecurity", "timestamp": "2025-02-10T10:15:00Z"},
    {"text": "Expanding AcmeCorp's market reach by their #Marketing department", "hashtag": "#Marketing", "timestamp": "2025-02-10T10:16:00Z"},
    {"text": "Operational failures in #RetailOps seen by AcmeCorp", "hashtag": "#RetailOps", "timestamp": "2025-02-10T10:17:00Z"},
    {"text": "Sustainable innovation in green #IT practices at AcmeCorp", "hashtag": "#IT", "timestamp": "2025-02-10T10:18:00Z"},
    {"text": "Excellence in employee care in #HR led by AcmeCorp", "hashtag": "#HR", "timestamp": "2025-02-10T10:19:00Z"}
]

# Track the index to send tweets in order and loop when reaching the end
tweet_index = 0

# Continuously send 2 tweets every 5 seconds
# Ensure all messages are encoded as UTF-8 JSON
while True:
    event_data_batch = producer.create_batch()
    
    sent_tweets = []  # ✅ Track which tweets are being sent
    
    for _ in range(2):  # ✅ Send exactly 2 tweets per batch
        random_tweet = random.choice(tweets)  # ✅ Pick a random tweet
        random_magazine = random.choice(it_magazines)  # ✅ Pick a random IT magazine

        # Add the random IT Magazine as our "news source" followed by a colon and then randomised text
        prefixed_text = f"{random_magazine}: {random_tweet['text']}"

        # Construct the final tweet structure
        tweet_payload = {
            "text": prefixed_text,
            "hashtag": random_tweet["hashtag"],
            "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())  # ✅ Dynamic timestamp
        }
        
        tweet_json = json.dumps(tweet_payload, ensure_ascii=False)
        encoded_message = base64.b64encode(tweet_json.encode("utf-8")).decode("utf-8")
        event_data_batch.add(EventData(encoded_message))

        # Move to the next tweet
        tweet_index+=1

    # Send the batch to the Event Hub
    producer.send_batch(event_data_batch)
    
    print(f"✅ Sent tweets {tweet_index-1} and {tweet_index} to Event Hub.") 

    time.sleep(5)
