from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, to_json, struct
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from pyspark.sql.avro.functions import from_avro, to_avro

with open('/home/jovyan/work/schema.avsc', 'r') as f:
    avro_schema = f.read()

spark = (SparkSession.builder
    .appName("ETLPipeline")
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.apache.spark:spark-avro_2.12:3.5.0")
    .config("spark.kafka.bootstrap.servers", "kafka:29092")
    .getOrCreate())

spark.sparkContext.setLogLevel("WARN")


schema = StructType([
    StructField("first_name", StringType(), True),
	StructField("last_name", StringType(), True),
    StructField("age", IntegerType(), True),
])

print("=" * 50)
print("ETL Pipeline запущен!")
print("=" * 50)


df_kafka = (spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "input-data")
    .option("startingOffsets", "earliest")
    .load())


#df_parsed = df_kafka.selectExpr("CAST(value AS STRING) as json_string")
#df_with_schema = df_parsed.select(from_json(col("json_string"), schema).alias("data"))
#df_extracted = df_with_schema.select("data.*")

df_with_schema = df_kafka.select(from_avro(col("value"), avro_schema).alias("data"))
df_extracted = df_with_schema.select("data.*")

df_filtered = df_extracted.filter(col("age") > 21)


#df_to_kafka = df_filtered.select(
#    to_json(struct(col("first_name"), col("last_name"), col("age"))).alias("value")
#)
df_to_kafka = df_filtered.select(
    to_avro(struct(col("first_name"), col("last_name"), col("age"))).alias("value")
)

query = (df_to_kafka.writeStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("topic", "output-data")
    .option("checkpointLocation", "/tmp/checkpoint")
    .start())

query.awaitTermination()