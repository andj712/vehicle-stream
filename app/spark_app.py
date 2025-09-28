from pyspark.sql import SparkSession
from pyspark.sql.functions import split, col, when, broadcast
from pyspark.sql.types import StructType, StructField, DoubleType, IntegerType

# 1. Kreiraj SparkSession
spark = SparkSession.builder.appName("DrivingSafety").getOrCreate()

# 2. Kafka stream iz teme vehicle_data
veh_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "vehicle_data") \
    .option("startingOffsets", "earliest") \
    .load()

# (opciono) Kafka stream iz teme signs — zasad ga ne koristimo
sign_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "traffic_signs") \
    .option("startingOffsets", "earliest") \
    .load()

# 3. Parsiraj vehicle CSV poruke
veh_lines = veh_stream.selectExpr("CAST(value AS STRING) as line")
cols = ["date","time","asset","driver","type","gpsAcc","gpsDir","gpsDirVal",
        "gpsPos","ignition","odometer","rpm","speed","seatbelt","panic","power","G"]

veh_df = veh_lines.select(*[
    split(col("line"), ",").getItem(i).alias(cols[i])
    for i in range(len(cols))
])

veh_df = veh_df.withColumn("lat", split(col("gpsPos"), " ").getItem(0).cast("double")) \
               .withColumn("lon", split(col("gpsPos"), " ").getItem(1).cast("double"))

# 4. Staticki skup znakova (kasnije može i stream)
sign_schema = StructType([
    StructField("lat", DoubleType()), StructField("lon", DoubleType()),
    StructField("limit", IntegerType())
])
sign_data = [(22.321448, 56.519585, 40)]
signs_df = spark.createDataFrame(sign_data, sign_schema)

# 5. Join vozila sa znakovima (pojednostavljeno: cross join)
joined = veh_df.crossJoin(broadcast(signs_df))

# 6. Dodaj status: SAFE ili DANGEROUS
classified = joined.withColumn(
    "status",
    when(col("speed").cast("int") > col("limit"), "DANGEROUS").otherwise("SAFE")
)

# 7. Snimi rezultat u CSV (streaming sink) - FIXED PATHS
query = classified.select("time", "asset", "speed", "limit", "status") \
    .writeStream \
    .outputMode("append") \
    .format("csv") \
    .option("checkpointLocation", "/app/checkpoint") \
    .option("path", "/app/output") \
    .option("header", "true") \
    .trigger(processingTime="10 seconds") \
    .start()

# Add some logging
import time
print("=== Streaming query started ===")
print(f"Query ID: {query.id}")

query.awaitTermination()