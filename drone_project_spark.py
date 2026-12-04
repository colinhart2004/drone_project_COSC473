from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, avg, window, timestamp_seconds
from pyspark.sql.types import StructType, StructField, DoubleType, IntegerType, StringType

#create a spark streaming session
spark = SparkSession.builder.appName("DroneTelemetry").config("spark.jars.packages","org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0").getOrCreate()

#define the schema Kafka messages will be presented in 
schema = StructType([
    StructField("timestamp", DoubleType()),
    StructField("height_m", DoubleType()),
    StructField("angle_roll", DoubleType()),
    StructField("angle_pitch", DoubleType()),
    StructField("angle_yaw", DoubleType()),
    StructField("battery", DoubleType())
])

#read drone_telemetry message from kafka
raw_df = (spark.readStream
          .format("kafka")
          .option("kafka.bootstrap.servers", "localhost:9092")
          .option("subscribe", "drone_telemetry")
          .load())

#structure the drone_telemetry into the schema defined above
telemetry_df = (
    raw_df.select(from_json(col("value").cast("string"), schema).alias("data"))
    .select("data.*")
    .withColumn("event_time", timestamp_seconds(col("timestamp")))
)

#aggregate drone_telemetry by 10 second intervals, finding averages
agg_df = (telemetry_df
          .groupBy(window(col("event_time"), "10 seconds"))
          .agg(
              avg("height_m").alias("avg_height"),
              avg("battery").alias("avg_battery"),
              avg("angle_roll").alias("avg_roll"),
              avg("angle_pitch").alias("avg_pitch"),
              avg("angle_yaw").alias("avg_yaw")

          )
          .select(col("window.start").alias("start_time"),
                  col("window.end").alias("end_time"),
                  "avg_height",
                  "avg_battery",
                  "avg_roll",
                  "avg_pitch",
                  "avg_yaw")
            .orderBy("start_time")
)

#write given df to a .csv in the aggregated_telemetry folder, merging into 1 .csv
def write_csv_batch(batch_df,batch_id):
    if not batch_df.isEmpty():
        (
            batch_df.coalesce(1)
            .write
            .mode("overwrite")
            .option("header","true")
            .csv("aggregated_telemetry")
        )

#create the writeStream for agg_df, specifying checkpoint_dir to save internal progress at
#will output the complete stream of 10 second average data from start to the point this runs
query = (agg_df.writeStream
         .outputMode("complete")
         .option("checkpointLocation", "checkpoint_dir")
         .foreachBatch(write_csv_batch)
         .start())

query.awaitTermination()