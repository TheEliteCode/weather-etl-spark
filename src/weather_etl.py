from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Weather ETL Project")
    .getOrCreate()
)


weather_df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("data/weather.csv")
)

weather_df.show()

weather_df.printSchema()

weather_df.describe().show()


print("Rows before removing duplicates:", weather_df.count())

weather_df = weather_df.dropDuplicates()
print("Rows after removing duplicates:", weather_df.count())    


from pyspark.sql.functions import col, sum 

weather_df.select(
    *[
        sum(col(c).isNull().cast("int")).alias(c)
        for c in weather_df.columns
    ]
).show()


filled_df = weather_df.fillna({
    "temp": 20,
    "rhum": 50,
    "clamt": 0
})

filled_df.show()

print("Original rows:", weather_df.count())
print("Rows after filling missing values:", filled_df.count())


from pyspark.sql.functions import when, col

weather_df = weather_df.withColumn(
    "clamt",
    when(col("clamt").isNull(), 0)
    .otherwise(col("clamt"))
)

weather_df.show()

weather_df = weather_df.withColumn(
    "temp",
    when(col("temp").isNull(), 20)
    .when(col("temp") < 0, 0)
    .otherwise(col("temp"))
)