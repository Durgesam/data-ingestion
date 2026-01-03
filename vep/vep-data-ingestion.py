# Databricks notebook source
# MAGIC %md
# MAGIC ### 1. Importing Libraries

# COMMAND ----------

# Import required libraries  
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import *
import zstandard as zstd
import json

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE DATABASE IF NOT EXISTS vep

# COMMAND ----------

# Defining the path variables
state_store_path = "/mnt/state-store/vep/"

# Checkpoint path
checkpoint_path = state_store_path+"checkpoints/vep_checkpoints"
spark.sparkContext.setCheckpointDir(checkpoint_path)

# Offsets path
offsets_file_path = state_store_path+"offsets/vep_eventhub_offsets"

# Target file path
target_file_path = "/mnt/landing-zone/vep_raw"

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Helper Functions

# COMMAND ----------

# Function to read Kafka offsets from file  
def read_offsets_from_file(offsets_file_path):
  try:
    # read the offsets from the file  
    file_content = dbutils.fs.head(offsets_file_path)  
    starting_offsets = json.loads(file_content)
    return json.dumps({"vep.adapter.virtual.univision":starting_offsets})
  except:
    return "earliest"

# COMMAND ----------

# Function to store Kafka offsets to file  
def store_offsets_to_file(df, offsets_file_path):

  # Store the ending offsets after the job is completed
  ending_offsets_df = df.groupBy("partition").agg(F.max(F.col("offset")).alias("max_offset"))

  # Collect the offsets as a list of dictionaries  
  ending_offsets_list = ending_offsets_df.collect()

  # Convert the list of Row objects to a dictionary with partition as the key and max_offset + 1 as the value
  offsets_dict = {row['partition']: row['max_offset'] + 1 for row in ending_offsets_list} 

  # Convert the offsets dictionary to JSON string
  json_data = json.dumps(offsets_dict)  

  # Write the JSON string to the file using dbutils.fs.put  
  dbutils.fs.put(offsets_file_path, json_data, overwrite=True)

# COMMAND ----------

# Function to write data to ADLS  
def create_delta_table(df, schema, mode, path):
  df.write \
  .format("delta") \
  .partitionBy("date")\
  .mode(mode) \
  .option("mergeSchema" , "True") \
  .saveAsTable(schema,path=path)
  spark.sql('OPTIMIZE ' + schema)
  spark.sql('VACUUM ' + schema)

# COMMAND ----------

# Function to decompress the data
def streamDecompress(val):
    try:    
        dctx = zstd.ZstdDecompressor()
        decompressed_data = dctx.decompress(val)
        return decompressed_data.decode('utf-8')
    except Exception as e:
        print(f"Error decompressing data: {e}")
        return None

streamDecompress_udf = udf(lambda x: streamDecompress(x))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3. Reading

# COMMAND ----------

# MAGIC %md
# MAGIC #### 3.1 Reading Offsets

# COMMAND ----------

# Read starting offsets from file
starting_offsets = read_offsets_from_file(offsets_file_path)
ending_offsets = "latest"

# COMMAND ----------

# MAGIC %md
# MAGIC #### 3.2 Configuration

# COMMAND ----------

# Event Hubs configuration
EH_NAMESPACE                    = dbutils.secrets.get(scope="databricks-keyvault-scope",key="vep-eventhub-namespace")
EH_NAME                         = dbutils.secrets.get(scope="databricks-keyvault-scope",key="vep-eventhub-name")
EH_CONN_SHARED_ACCESS_KEY_NAME  = dbutils.secrets.get(scope="databricks-keyvault-scope",key="vep-eventhub-access-key-name")
EH_CONN_SHARED_ACCESS_KEY_VALUE = dbutils.secrets.get(scope="databricks-keyvault-scope",key="vep-eventhub-access-key-secret")
EH_CONN_STR                     = f"Endpoint=sb://{EH_NAMESPACE}.servicebus.windows.net/;SharedAccessKeyName={EH_CONN_SHARED_ACCESS_KEY_NAME};SharedAccessKey={EH_CONN_SHARED_ACCESS_KEY_VALUE}"

# Kafka Consumer configuration
KAFKA_OPTIONS = {
  "kafka.bootstrap.servers"  : f"{EH_NAMESPACE}.servicebus.windows.net:9093",
  "subscribe"                : EH_NAME,
  "kafka.sasl.mechanism"     : "PLAIN",
  "kafka.security.protocol"  : "SASL_SSL",
  "kafka.sasl.jaas.config"   : f"kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required username=\"$ConnectionString\" password=\"{EH_CONN_STR}\";",
  "kafka.request.timeout.ms" : 60000,
  "kafka.session.timeout.ms" : 30000,
  "maxOffsetsPerTrigger"     : 50000,
  "failOnDataLoss"           : "false",
  "kafka.group.id"           : "CCDA-spark-vep-ingestion",
  "startingOffsets"          : starting_offsets,
  "endingOffsets"            : ending_offsets
}

# COMMAND ----------

# MAGIC %md
# MAGIC #### 3.3 Reading Data

# COMMAND ----------

# Initializing Spark session
spark = SparkSession.builder.appName("vep-ingestion").getOrCreate()

# Reading data
vep_df = spark.read.format("kafka").options(**KAFKA_OPTIONS).load().checkpoint()

# Decompressing the value
vep_df = vep_df.withColumn("value", streamDecompress_udf(F.col("value")))

# Creating data column
vep_df = vep_df.withColumn("date", F.to_date(F.col("timestamp")))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4. Writing

# COMMAND ----------

# MAGIC %md
# MAGIC #### 4.1 Writing data and Offsets

# COMMAND ----------

# Writing data to landing zone
if len(vep_df.head(1))>0:
  schema = "vep.vep_raw"
  mode = "append"
  path = target_file_path
  create_delta_table(vep_df, schema, mode, path)
  store_offsets_to_file(vep_df,offsets_file_path)
else:
  dbutils.notebook.exit("No data to write")
