from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum, when

# =====================
# CREATE SPARK SESSION
# =====================

spark = (
    SparkSession.builder
    .appName("Weather ETL Project")
    .getOrCreate()
)

# =====================
# EXTRACT
# =====================

weather_df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("data/weather.csv")
)

print("Raw Dataset")
weather_df.show()

# =====================
# INSPECT DATA
# =====================

weather_df.printSchema()

weather_df.describe().show()

# =====================
# REMOVE DUPLICATES
# =====================

print("Rows before removing duplicates:", weather_df.count())

weather_df = weather_df.dropDuplicates()

print("Rows after removing duplicates:", weather_df.count())

# =====================
# CHECK MISSING VALUES
# =====================

weather_df.select(
    *[
        sum(col(c).isNull().cast("int")).alias(c)
        for c in weather_df.columns
    ]
).show()

# =====================
# HANDLE MISSING VALUES
# =====================

weather_df = weather_df.fillna({
    "temp": 20,
    "rhum": 50,
    "clamt": 0
})

print("Dataset after filling missing values")

weather_df.show()

# =====================
# DATA ENRICHMENT
# =====================

# Create is_humid column
weather_df = weather_df.withColumn(
    "is_humid",
    col("rhum") > 80
)

# Create temperature category
weather_df = weather_df.withColumn(
    "temperature_category",
    when(col("temp") < 25, "Cold")
    .when(col("temp") < 30, "Warm")
    .otherwise("Hot")
)

# Create weather status
weather_df = weather_df.withColumn(
    "weather_status",
    when(col("rhum") > 80, "Rain likely")
    .otherwise("Normal")
)

# =====================
# READ STATION METADATA
# =====================

stations_df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("data/stations.csv")
)

# =====================
# JOIN DATASETS
# =====================

weather_df = weather_df.join(
    stations_df,
    on="station",
    how="left"
)

print("Final Enriched Dataset")

weather_df.show()

# =====================
# SAVE TO CSV
# =====================

weather_df.write \
    .mode("overwrite") \
    .option("header", True) \
    .csv("output/weather_cleaned_csv")

# =====================
# STOP SPARK
# =====================

spark.stop()