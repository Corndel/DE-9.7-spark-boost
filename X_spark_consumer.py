# Import necessary libraries
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, count, window, desc
from pyspark.sql.types import StructType, StringType, TimestampType
import subprocess
import time

# Initialize Spark session inside Azure Synapse Spark Pool
spark = SparkSession.builder.appName("TweetConsumer").getOrCreate()

### 🔍 Automatically Detect Azure Resources ###
try:
    # Retrieve the only resource group (since there's only one)
    resource_group = subprocess.getoutput("az group list --query '[0].name' -o tsv").strip()

    # Get the Event Hub Namespace
    eventhub_namespace = subprocess.getoutput(f"az eventhubs namespace list --resource-group {resource_group} --query '[0].name' -o tsv").strip()

    # Get the Event Hub Instance Name
    eventhub_instance = subprocess.getoutput(f"az eventhubs eventhub list --resource-group {resource_group} --namespace-name {eventhub_namespace} --query '[0].name' -o tsv").strip()

    # Get the Event Hub connection string
    connection_string = subprocess.getoutput(f"az eventhubs namespace authorization-rule keys list --resource-group {resource_group} --namespace-name {eventhub_namespace} --name RootManageSharedAccessKey --query primaryConnectionString -o tsv").strip()

    # Get the Azure Storage Account Name
    storage_account = subprocess.getoutput(f"az storage account list --resource-group {resource_group} --query '[0].name' -o tsv").strip()

    # Construct Azure Data Lake path dynamically
    data_lake_path = f"abfss://source@{storage_account}.dfs.core.windows.net/processed_tweets"

    # Validate that all required values were retrieved successfully
    if not all([resource_group, eventhub_namespace, eventhub_instance, connection_string, storage_account]):
        raise ValueError("❌ Failed to retrieve one or more Azure resource details. Ensure your Azure CLI is logged in and configured correctly.")

    print(f"✅ Using Resource Group: {resource_group}")
    print(f"✅ Using Event Hub Namespace: {eventhub_namespace}")
    print(f"✅ Using Event Hub Instance: {eventhub_instance}")
    print(f"✅ Using Azure Storage Account: {storage_account}")
    print(f"✅ Writing to Data Lake Path: {data_lake_path}")

except Exception as e:
    print("⚠️ Error retrieving Azure resources:", e)
    raise

### 🛠 Configure Spark to Read from Event Hub ###
eh_conf = {
    "eventhubs.connectionString": connection_string
}

### 📜 Define Schema for Incoming Tweets ###
schema = StructType() \
    .add("text", StringType()) \
    .add("hashtag", StringType()) \
    .add("timestamp", TimestampType())

### 📥 Read from Event Hub as a Streaming DataFrame ###
try:
    tweets_df = spark.readStream \
        .format("eventhubs") \
        .options(**eh_conf) \
        .load() \
        .select(from_json(col("body").cast("string"), schema).alias("tweet")) \
        .select("tweet.*")

except Exception as e:
    print("❌ Failed to read from Event Hub. Check if the producer is running.")
    raise

### 📊 Count Hashtags in 20-Second Windows ###
hashtag_counts = tweets_df \
    .groupBy(window(col("timestamp"), "20 seconds"), col("hashtag")) \
    .agg(count("*").alias("count")) \
    .orderBy(desc("count"))

### ✅ Write results to console (for debugging) ###
try:
    query = hashtag_counts.writeStream \
        .outputMode("complete") \
        .format("console") \
        .start()

    print("✅ Streaming query successfully started.")

except Exception as e:
    print("❌ Error starting streaming query:", e)
    raise

### 💾 Save results to Azure Data Lake ###
try:
    hashtag_counts.writeStream \
        .outputMode("append") \
        .format("parquet") \
        .option("path", data_lake_path) \
        .option("checkpointLocation", f"{data_lake_path}/checkpoints") \
        .start()

    print("✅ Successfully writing to Azure Data Lake.")

except Exception as e:
    print("❌ Error writing to Azure Data Lake:", e)
    raise

### 🔄 Keep Streaming Alive ###
query.awaitTermination()
