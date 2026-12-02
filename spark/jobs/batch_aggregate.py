from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, count, max, min, window

HDFS_ROOT = "hdfs://namenode:8020/nilm"

spark = SparkSession.builder.appName("nilm-hourly-aggregate").getOrCreate()
power = spark.read.parquet(f"{HDFS_ROOT}/silver/power_readings")

hourly = (power.groupBy("houseId", window("eventTime", "1 hour").alias("hour"))
          .agg(avg("activePower").alias("avg_active_power"),
               max("activePower").alias("max_active_power"),
               min("activePower").alias("min_active_power"),
               count("*").alias("sample_count")))

(hourly.write.mode("overwrite")
 .parquet(f"{HDFS_ROOT}/gold/hourly_power"))

spark.stop()
