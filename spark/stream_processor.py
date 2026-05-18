#Imports

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

#Create Spark Session
spark = SparkSession.builder \
    .appName("TelecomAnalytics") \
    .master("local[*]") \
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1,"
        "org.postgresql:postgresql:42.7.3"
    ) \
    .getOrCreate()

#Reduce Logs
spark.sparkContext.setLogLevel("ERROR")

#Schema Definition
schema = StructType([
    StructField("cdr_data_partition_key", StringType(), True),
    StructField("external_id", StringType(), True),
    StructField("type_id_usg", IntegerType(), True),
    StructField("jurisdiction", IntegerType(), True),
    StructField("primary_units", IntegerType(), True),
    StructField("second_units", IntegerType(), True),
    StructField("third_units", IntegerType(), True),
    StructField("rate_usage_id", IntegerType(), True),
    StructField("amount", DoubleType(), True),
    StructField("implied_decimal", IntegerType(), True)
])

#Read Streaming Data
df = spark.readStream\
    .format("kafka")\
    .option("kafka.bootstrap.servers", "redpanda:29092")\
    .option("subscribe", "cdr-topic")\
    .load()

#Convert Kafka Bytes to Text
df_json = df.withColumn("value", col("value").cast(StringType()))

#Parse JSON
df_parse = df_json.select(from_json(col("value"), schema).alias("data")).select("data.*")
#Output Stream
def write_to_postgres(batch_df, batch_id):

    print(f"Writing batch {batch_id}")

    batch_df.write \
        .format("jdbc") \
        .option(
            "url",
            "jdbc:postgresql://postgres:5432/telecomdb"
        ) \
        .option(
            "dbtable",
            "cdr_data"
        ) \
        .option(
            "user",
            "admin"
        ) \
        .option(
            "password",
            "admin"
        ) \
        .option(
            "driver",
            "org.postgresql.Driver"
        ) \
        .mode("append") \
        .save()

query = df_parse.writeStream \
    .foreachBatch(write_to_postgres) \
    .outputMode("append") \
    .start()

#Keep Running
query.awaitTermination()