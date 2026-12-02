from pyspark.sql import SparkSession
from pyspark.sql.functions import col, date_format, from_json, struct, timestamp_seconds, to_json
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

KAFKA_TOPIC = "power.raw.v1"
HDFS_ROOT = "hdfs://namenode:8020/nilm"

schema = StructType([
    StructField("eventId", StringType(), False),
    StructField("houseId", StringType(), False),
    StructField("channelId", StringType(), False),
    # Spring Kafka JsonSerializer emits Instant as epoch seconds (for example, 1698591600.0).
    StructField("eventTime", DoubleType(), False),
    StructField("activePower", DoubleType(), True),
    StructField("voltage", DoubleType(), True),
    StructField("current", DoubleType(), True),
    StructField("powerFactor", DoubleType(), True),
    StructField("sourceFile", StringType(), False),
    StructField("schemaVersion", StringType(), False),
])


def write_batch(batch_df, batch_id):
    if batch_df.isEmpty():
        return

    bronze = batch_df.select(
        to_json(struct("eventId", "houseId", "channelId", "eventTime", "activePower",
                       "voltage", "current", "powerFactor", "sourceFile", "schemaVersion")).alias("value"),
        "kafka_timestamp")
    bronze.write.mode("append").json(f"{HDFS_ROOT}/bronze/power_readings")

    silver = batch_df.withColumn("event_date", date_format(col("eventTime"), "yyyy-MM-dd"))
    (silver.write.mode("append")
     .option("maxRecordsPerFile", 100000)
     .partitionBy("event_date", "houseId")
     .parquet(f"{HDFS_ROOT}/silver/power_readings"))


spark = (SparkSession.builder
         .appName("nilm-power-stream")
         .config("spark.sql.shuffle.partitions", "4")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# Consumer 
raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:9092") # kafka:9092 연결
       .option("subscribe", KAFKA_TOPIC) # 토픽 구독
       .option("startingOffsets", "earliest") # 남아있는 처음 메시지부터 읽기 
       .load()) # 새메시지가 들어오면 계속 읽기 

events = (raw.select(from_json(col("value").cast("string"), schema).alias("payload"),
                     col("timestamp").alias("kafka_timestamp"))
          .filter(col("payload").isNotNull())
          .select("payload.*", "kafka_timestamp")
          .withColumn("eventTime", timestamp_seconds(col("eventTime")))
          .withWatermark("eventTime", "5 minutes")
          .dropDuplicates(["eventId"]))

query = (events.writeStream
         .foreachBatch(write_batch)
         .option("checkpointLocation", f"{HDFS_ROOT}/checkpoints/power_readings")
         .outputMode("append")
         .start())
query.awaitTermination()
