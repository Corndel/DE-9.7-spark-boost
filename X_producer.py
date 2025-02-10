from azure.eventhub import EventHubProducerClient, EventData
import json
import time

eventhub_name = "your-event-hub-name"
producer = EventHubProducerClient.from_connection_string("your-connection-string", eventhub_name=eventhub_name)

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

while True:
    event_data_batch = producer.create_batch()
    for tweet in tweets:
        event_data_batch.add(EventData(json.dumps(tweet)))
    producer.send_batch(event_data_batch)
    time.sleep(5)
