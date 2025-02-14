# 🛠 Spark Streaming Consumer for Azure Event Hub in Azure Synapse
# 🚀 This script processes real-time tweets from Event Hub and writes analytics to Azure Data Lake.
# ❗ IMPORTANT: This script runs inside an Azure Synapse Spark Pool (not in a local Python environment).

from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, count, window, udf, expr
from pyspark.sql.types import StructType, StringType, TimestampType, BooleanType
import json
import base64

# 🔹 STEP 1: Manually Retrieve the Event Hub Connection String 
# The easiest way to do it is to check the logs of your Producer!
# When the producer starts, it prints the connection string into the console.
# This should still be visible in your Cloud Shell (in the original tab you had).
# If that's unavailable, follow these steps:
# 1️⃣ Open the **Azure Portal** (https://portal.azure.com).
# 2️⃣ Navigate to **Event Hubs**.
# 3️⃣ Click on your **Event Hub Namespace** (e.g., `eventhubsXXXXXX`).
# 4️⃣ Under "Entities", select your **Event Hub Instance** (e.g., `ehinstanceXXXXXX`).
# 5️⃣ In the left sidebar, go to **Shared Access Policies**.
# 6️⃣ Click on the policy named **EventHubSharedAccessPolicy**.
# 7️⃣ Copy the **Primary Connection String** and paste it below.

# ❗ Manually set the connection string here:
connection_string = "Endpoint=sb://eventhubXXXXXXXXXXXX.servicebus.windows.net/..."

# 🔹 STEP 2: Define the Suffix (Postfix) Assigned to Your Resources
# The same **suffix** (postfix) used in the ARM template must be set here.
postfix = "xxxxxxxxxxxx"  # 🔴 Replace with your assigned suffix from the ARM deployment.

# 🔹 STEP 3: Construct Dynamic Resource Names
eventhub_namespace = f"eventhub{postfix}"
eventhub_instance = f"ehinstance{postfix}"
storage_account_name = f"datalake{postfix}"
data_lake_path = f"abfss://source@{storage_account_name}.dfs.core.windows.net/processed-tweets"

# 🔹 STEP 4: Initialize Spark Session (Runs in Azure Synapse Spark Pool)
spark = SparkSession.builder.appName("TweetConsumer").getOrCreate()

# ✅ Print configuration details for verification
print(f"✅ Using Event Hub Namespace: {eventhub_namespace}")
print(f"✅ Using Event Hub Instance: {eventhub_instance}")
print(f"✅ Using Azure Storage Account: {storage_account_name}")
print(f"✅ Writing to Data Lake Path: {data_lake_path}")

# 🔹 STEP 5: Configure Spark to Read from Event Hub
if not connection_string or "Endpoint=" not in connection_string:
    print("❌ Connection string is missing or incorrectly set! Ensure you've copied it correctly from the Azure UI.")

eh_conf = {"eventhubs.connectionString": spark._jvm.org.apache.spark.eventhubs.EventHubsUtils.encrypt(connection_string)}

# 🔹 STEP 6: Define Schema for Incoming Tweet Data
schema = StructType() \
    .add("text", StringType()) \
    .add("hashtag", StringType()) \
    .add("timestamp", TimestampType())

# 🔹 STEP 7: Define Validation Logic for Consuming Data

# UDF to decode base64 (which is how we store event data in Event Hub)

def decode_base64(encoded_str):
    try:
        return base64.b64decode(encoded_str).decode("utf-8")
    except Exception as e:
        return None  # Prevents stream crashes on malformed data

decode_base64_udf = udf(decode_base64, StringType())

def is_valid_json(data):
    try:
        if data is None:
            return False
        decoded_data = data.encode("utf-8").decode("utf-8")  # Ensures valid UTF-8 encoding
        parsed = json.loads(decoded_data)
        return isinstance(parsed, dict) and all(k in parsed for k in ["text", "hashtag", "timestamp"])
    except (json.JSONDecodeError, UnicodeDecodeError, TypeError):
        return False

is_valid_json_udf = udf(is_valid_json, BooleanType())

# 🔹 STEP 8: Read Data from Event Hub as a Streaming DataFrame
try:
    raw_stream_df = spark.readStream \
    .format("eventhubs") \
    .options(**eh_conf) \
    .load()

    # Decode Base64 before parsing JSON
    decoded_stream_df = raw_stream_df.withColumn("decoded_body", decode_base64_udf(col("body")))

    # ✅ STEP 9: Validate and Filter JSON Data
    tweets_df = decoded_stream_df \
        .filter(is_valid_json_udf(col("decoded_body"))) \
        .select(from_json(col("decoded_body"), schema).alias("tweet")) \
        .select("tweet.*")

    print("✅ Successfully connected to Event Hub.")

except Exception as e:
    print("❌ ERROR: Failed to read from Event Hub. Skipping this batch.")
    print(f"   - Error Details: {e}")
    tweets_df = None  

# 🔹 STEP 10: Handle Aggregation in a Streaming Context
if tweets_df is not None:
    tweets_df = tweets_df.withWatermark("timestamp", "1 minute")  

    hashtag_counts = tweets_df \
        .groupBy(window(col("timestamp"), "30 seconds"), col("hashtag")) \
        .agg(count("*").alias("count"))
    
    # Merge partitions into 1 file per batch
    hashtag_counts = hashtag_counts.coalesce(1)  

    # ✅ STEP 11: Write Aggregated Data to Console (Debugging Only)
    try:
        query_console = hashtag_counts.writeStream \
            .outputMode("update") \
            .format("console") \
            .start()

        print("✅ Streaming query successfully started.")

    except Exception as e:
        print("❌ ERROR: Streaming query failed. Skipping this execution cycle.")
        print(f"   - Error Details: {e}")

    # ✅ STEP 12: Save Aggregated Data to Azure Data Lake (write every 30 secs)
    try:
        query_storage = hashtag_counts.writeStream \
            .outputMode("append") \
            .format("parquet") \
            .option("path", data_lake_path) \
            .option("checkpointLocation", f"{data_lake_path}/checkpoints") \
            .trigger(processingTime="30 seconds")\
            .start()

        print("✅ Successfully writing to Azure Data Lake.")

    except Exception as e:
        print("❌ ERROR: Data Lake write failed. Skipping this batch.")
        print(f"   - Error Details: {e}")

# ✅ STEP 13: Keep Streaming Process Running
# Ensure streaming process does not crash the notebook
try:
    if tweets_df is not None:
        query_console.awaitTermination()
except Exception as e:
    print(f"❌ ERROR: Stream encountered an issue but will continue running. Details: {e}")
