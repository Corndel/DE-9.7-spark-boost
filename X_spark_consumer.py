# Import necessary libraries
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, count, window, desc
from pyspark.sql.types import StructType, StringType, TimestampType

# Initialize Spark session (This runs inside Azure Synapse Spark Pool)
spark = SparkSession.builder.appName("TweetConsumer").getOrCreate()

# Automatically detect the resource group (Since only one exists)
import subprocess

resource_group = subprocess.getoutput("az group list --query '[0].name' -o tsv").strip()

# Retrieve the Event Hub Namespace dynamically
eventhub_namespace = subprocess.getoutput(f"az eventhubs namespace list --resource-group {resource_group} --query '[0].name' -o tsv").strip()

# Retrieve the Event Hub Instance Name dynamically
eventhub_instance = subprocess.getoutput(f"az eventhubs eventhub list --resource-group {resource_group} --namespace-name {eventhub_namespace} --query '[0].name' -o tsv").strip()

# Retrieve the Event Hub connection string dynamically
connection_string = subprocess.getoutput(f"az eventhubs namespace authorization-rule keys list --resource-group {resource_group} --namespace-name {eventhub_namespace} --name RootManageSharedAccessKey --query primaryConnectionString -o tsv").strip()

# Validate that values were retrieved successfully
if not resource_group or not eventhub_namespace or not eventhub_instance or not connection_string:
    raise ValueError("Failed to retrieve required Azure Event Hub details. Ensure your Azure CLI is logged in and configured correctly.")

# Define Event Hub configurations
eh_conf = {
    "eventhubs.connectionString": connection_string
}

# Define Schema for incoming tweets
schema = StructType([
    StructType().add("text", StringType()) \
                .add("hashtag", StringType()) \
                .add("timestamp", TimestampType())
])

# Read from Event Hub as a streaming DataFrame
tweets_df = spark.readStream \
    .format("eventhubs") \
    .options(**eh_conf) \
    .load() \
    .select(from_json(col("body").cast("string"), schema).alias("tweet")) \
    .select("tweet.*")

# Perform real-time hashtag counting using Spark Streaming
hashtag_counts = tweets_df \
    .groupBy(window(col("timestamp"), "10 minutes"), col("hashtag")) \
    .agg(count("*").alias("count")) \
    .orderBy(desc("count"))

# Write results to console (for debugging)
query = hashtag_counts.writeStream \
    .outputMode("complete") \
    .format("console") \
    .start()

# Save results to Azure Data Lake (Change storage path as needed)
storage_account = subprocess.getoutput("az storage account list --resource-group {} --query '[0].name' -o tsv".format(resource_group)).strip()
data_lake_path = f"abfss://source@{storage_account}.dfs.core.windows.net/processed_tweets"

hashtag_counts.writeStream \
    .outputMode("append") \
    .format("parquet") \
    .option("path", data_lake_path) \
    .option("checkpointLocation", f"{data_lake_path}/checkpoints") \
    .start()

# Await termination of streaming job
query.awaitTermination()
