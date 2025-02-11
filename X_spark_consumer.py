# 🛠 Spark Streaming Consumer for Azure Event Hub in Azure Synapse
# 🚀 This script processes real-time tweets from Event Hub and writes analytics to Azure Data Lake.
# ❗ IMPORTANT: This script runs inside an Azure Synapse Spark Pool (not in a local Python environment).

from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, count, window, desc
from pyspark.sql.types import StructType, StringType, TimestampType

# 🔹 STEP 1: Manually Retrieve the Event Hub Connection String 
# The easiest way to do it is to check the logs of your Producer!
# When the producer starts, it prints the connection string into the console.
# This should still be visible in your Cloud Shell (in the original tab you had)
# If that's unavailable, follow the following steps instead:
# Since the consumer does not have access to 'az' CLI commands, you need to manually get the connection string.

# 🔸 Instructions to Retrieve the Connection String from the Azure UI:
# 1️⃣ Open the **Azure Portal** (https://portal.azure.com).
# 2️⃣ Navigate to **Event Hubs**.
# 3️⃣ Click on your **Event Hub Namespace** (e.g., `eventhubsXXXXXX`).
# 4️⃣ Under "Entities", select your **Event Hub Instance** (e.g., `ehinstanceXXXXXX`).
# 5️⃣ In the left sidebar, go to **Shared Access Policies**.
# 6️⃣ Click on the policy named **EventHubSharedAccessPolicy**.
# 7️⃣ Copy the **Primary Connection String** and paste it below.

# ❗ Manually set the connection string here:
connection_string = "Endpoint=sb://eventhubsXXXXXX.servicebus.windows.net/;SharedAccessKeyName=EventHubSharedAccessPolicy;SharedAccessKey=XXXXX;EntityPath=ehinstanceXXXXXX"

# 🔹 STEP 2: Define the Suffix (Postfix) Assigned to Your Resources
# The same **suffix** (postfix) used in the ARM template must be set here.
postfix = "XXXXXX"  # 🔴 Replace this with your assigned suffix from the ARM deployment.

# 🔹 STEP 3: Construct Dynamic Resource Names
eventhub_namespace = f"eventhub{postfix}"
eventhub_instance = f"ehinstance{postfix}"
storage_account_name = f"datalake{postfix}"
data_lake_path = f"abfss://source@{storage_account_name}.dfs.core.windows.net/processed_tweets"

# 🔹 STEP 4: Initialize Spark Session (Runs in Azure Synapse Spark Pool)
spark = SparkSession.builder.appName("TweetConsumer").getOrCreate()

# ✅ Print configuration details for verification
print(f"✅ Using Event Hub Namespace: {eventhub_namespace}")
print(f"✅ Using Event Hub Instance: {eventhub_instance}")
print(f"✅ Using Azure Storage Account: {storage_account_name}")
print(f"✅ Writing to Data Lake Path: {data_lake_path}")

# 🔹 STEP 5: Configure Spark to Read from Event Hub
if not connection_string or "Endpoint" not in connection_string:
    raise ValueError("❌ Connection string is missing or incorrectly set! Please follow the instructions above to retrieve it.")

eh_conf = {"eventhubs.connectionString": connection_string}

# 🔹 STEP 6: Define Schema for Incoming Tweet Data
schema = StructType() \
    .add("text", StringType()) \
    .add("hashtag", StringType()) \
    .add("timestamp", TimestampType())

# 🔹 STEP 7: Read Data from Event Hub as a Streaming DataFrame
try:
    tweets_df = spark.readStream \
        .format("eventhubs") \
        .options(**eh_conf) \
        .load() \
        .select(from_json(col("body").cast("string"), schema).alias("tweet")) \
        .select("tweet.*")

    print("✅ Successfully connected to Event Hub.")

except Exception as e:
    print("❌ ERROR: Failed to read from Event Hub. Please check:")
    print("   - Is the producer script running?")
    print("   - Did you copy the correct connection string?")
    print("   - Does the connection string have 'EntityPath' correctly set?")
    print("   - Check Event Hub metrics in Azure to see if events are arriving.")
    raise e

# 🔹 STEP 8: Aggregate Hashtag Counts in 20-Second Windows
#Spark requires a watermark when using windowed aggregations in streaming.
#This prevents excessive memory use and handles late-arriving data.
hashtag_counts = tweets_df \
    .withWatermark("timestamp", "1 minute") \  # Allows late data up to 1 min
    .groupBy(window(col("timestamp"), "20 seconds"), col("hashtag")) \
    .agg(count("*").alias("count")) \
    .orderBy(desc("count"))


# 🔹 STEP 9: Write the Aggregated Data to Console for Debugging
try:
    query = hashtag_counts.writeStream \
        .outputMode("complete") \
        .format("console") \
        .start()

    print("✅ Streaming query successfully started.")

except Exception as e:
    print("❌ ERROR: Failed to start streaming query. Possible causes:")
    print("   - The Event Hub instance might not be receiving events.")
    print("   - The schema definition might not match the incoming data format.")
    print("   - There could be a connectivity issue with Azure Synapse.")
    raise e

# 🔹 STEP 10: Save Aggregated Data to Azure Data Lake
# use complete mode to overwrite data each update.
try:
    hashtag_counts.writeStream \
        .outputMode("append") \
        .format("parquet") \
        .option("path", data_lake_path) \
        .option("checkpointLocation", f"{data_lake_path}/checkpoints") \
        .start()

    print("✅ Successfully writing to Azure Data Lake.")

except Exception as e:
    print("❌ ERROR: Failed to write data to Data Lake. Please check:")
    print("   - Does the storage account exist?")
    print("   - Did you configure firewall rules to allow Synapse access?")
    print("   - Is the correct storage path being used?")
    raise e

# 🔹 STEP 11: Keep Streaming Process Running
query.awaitTermination()
