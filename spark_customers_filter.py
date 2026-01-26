from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StringType

spark = SparkSession.builder \
    .appName("CustomerStreamRT") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

schema = StructType() \
    .add("id", StringType()) \
    .add("name", StringType()) \
    .add("country", StringType())

df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "customers-raw") \
    .load()

parsed = df.select(
    from_json(col("value").cast("string"), schema).alias("data")
)

usa = parsed.filter(col("data.country") == "USA")
invalid = parsed.filter(col("data.country").isNull())

# USA → HDFS
usa.select("data.*") \
   .writeStream \
   .format("json") \
   .option("path", "/user/spark/customers_usa") \
   .option("checkpointLocation", "/user/spark/checkpoints/customers_usa") \
   .start()

# USA → Kafka
usa.selectExpr("to_json(data) AS value") \
   .writeStream \
   .format("kafka") \
   .option("kafka.bootstrap.servers", "localhost:9092") \
   .option("topic", "customers-usa") \
   .option("checkpointLocation", "/user/spark/checkpoints/customers_usa_kafka") \
   .start()

# Invalides → Kafka alerts
invalid.selectExpr(
    "to_json(named_struct('reason', 'missing_country')) AS value"
).writeStream \
 .format("kafka") \
 .option("kafka.bootstrap.servers", "localhost:9092") \
 .option("topic", "customers-alerts") \
 .option("checkpointLocation", "/user/spark/checkpoints/customers_alerts") \
 .start()

spark.streams.awaitAnyTermination()