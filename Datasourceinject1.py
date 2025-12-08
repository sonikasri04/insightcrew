# Databricks notebook source
import requests,json
from pyspark.sql import *
from pyspark.sql.types import * 
from pyspark.sql.functions import *
from pyspark.sql.types import (
    StructType, 
    StructField, 
    StringType, 
    IntegerType,
    ArrayType
)
from pyspark.sql.functions import col
from dotenv import load_dotenv
import os

%pip install openpyxl
import pandas as pd
from pyspark.sql import SparkSession

# Load environment variables from .env
load_dotenv()

# COMMAND ----------

base_url = "https://developer.nps.gov/api/v1"

headers = {"X-Api-Key": os.getenv("NPS_API_KEY")}


# COMMAND ----------

def api(rel_url):
    limit = requests.get(base_url + rel_url, headers=headers).json()['total']
    return requests.get(base_url + rel_url + f"?limit={limit}", headers=headers).json()['data']

# COMMAND ----------

tours = api("/tours")
parking_lot = api("/parkinglots")
parks = api("/parks")
thingstodo = api("/thingstodo")
topics = api("/topics/parks")

# COMMAND ----------

# display(spark.createDataFrame(tours))

# COMMAND ----------



tour_schema = StructType([
    StructField('title', StringType(), True),
    StructField('description', StringType(), True),
    StructField('durationMin', StringType(), True),
    StructField('durationMax', StringType(), True),
    StructField("durationUnit", StringType(), True),
    StructField("park", StructType([StructField("parkCode", StringType(), True)]), True),
    StructField("images", ArrayType(StructType([StructField("url", StringType(), True)])), True)
])

df_tours1 = spark.createDataFrame(tours, tour_schema)

# Select only required columns
df_tours2 = df_tours1.select(
    col("title"),
    col("description"),
    col("park"),
    col("durationMin"),
    col("durationMax"),
    col("durationUnit"),
    col("images").getItem(0).alias("images")
)

df_tours = df_tours2.select(
    md5(concat(col('park.parkCode'), 'title','durationMin', 'durationMax', 'durationUnit')).alias('tour_id'),
    col("title"),
    col("description"),
    col("park.parkCode").alias("park_code"),
    col("durationMin").cast(IntegerType()),
    col("durationMax").cast(IntegerType()),
    col("durationUnit"),
    col("images.url").alias("images")
)

display(df_tours)
  

# COMMAND ----------

parkinglot_schema = StructType([
    StructField("name", StringType(), True),
    StructField("description", StringType(), True),
    StructField("relatedParks", ArrayType(
        StructType([
            StructField("parkCode", StringType(), True)
        ])
    ), True),
    StructField("fees", ArrayType(StructType([
            StructField("cost", StringType(), True)
        ])), True),
    StructField("accessibility", StructType([
        StructField("totalSpaces", IntegerType(), True)
    ]), True)
])

df_parkinglot1 = spark.createDataFrame(parking_lot, parkinglot_schema)

df_parkinglot_exp = df_parkinglot1.select(
    col("name"),
    col("description"),
    explode(col("relatedParks")).alias("park"),
    explode(col("fees.cost")).alias("cost"),
    col("accessibility.totalSpaces").alias("total_spaces")
)
# Select only required columns
df_parkinglot = df_parkinglot_exp.select(
    md5(concat(col('park.parkCode'), col('name'), col('cost'), col('total_spaces'))).alias('parkinglot_id'),
    col("name"),
    col("description"),
    col("park.parkCode").alias("park_code"),
    col("cost").cast(FloatType()),
    col("total_spaces")
).dropDuplicates()

display(df_parkinglot)

# COMMAND ----------

park_schema = StructType([
    StructField("url", StringType(), True),
    StructField("fullName", StringType(), True),
    StructField("parkCode", StringType(), True),
    StructField("description", StringType(), True),
    StructField("latitude", StringType(), True),
    StructField("longitude", StringType(), True),
    StructField("weatherInfo", StringType(), True),
    StructField("name", StringType(), True),
    StructField("designation", StringType(), True),
    StructField("images", ArrayType(
        StructType([
            StructField("url", StringType(), True)
        ])
    ), True),
    StructField("contacts", 
                StructType([StructField("phoneNumbers", ArrayType(StructType([StructField("phoneNumber", StringType(), True)])), True),
                StructField("emailAddresses", ArrayType(StructType([StructField("emailAddress", StringType(), True)])), True)])
                ,True),
    StructField("addresses", ArrayType(
        StructType([
            StructField("postalCode", StringType(), True),
            StructField("city", StringType(), True),
            StructField("stateCode", StringType(), True),
            StructField("countryCode", StringType(), True),
            StructField("provinceTerritoryCode", StringType(), True),
            StructField("line1", StringType(), True),
            StructField("line2", StringType(), True),
            StructField("line3", StringType(), True)
        ])
    ), True),
    StructField("operatingHours", ArrayType(
        StructType([
            StructField("standardHours", StructType(
                [
                  StructField("monday", StringType(), True),  
                  StructField("tuesday", StringType(), True), 
                  StructField("wednesday", StringType(), True), 
                  StructField("thursday", StringType(), True), 
                  StructField("friday", StringType(), True), 
                  StructField("saturday", StringType(), True), 
                  StructField("sunday", StringType(), True), 
                ]
            ), True)
        ])
    ), True)
])

# COMMAND ----------

df_park1 = spark.createDataFrame(parks, schema=park_schema) 

# COMMAND ----------

df_park_exp = df_park1.select(
    col("url"),
    col("fullName"),
    col("parkCode"),
    col("latitude"),
    col("longitude"),
    col("weatherInfo"),
    col("description"),
    col("name"),
    col("designation"),
    col("contacts.phoneNumbers").getItem(0)['phoneNumber'].alias("phone_number"),
    col("contacts.emailAddresses").getItem(0)['emailAddress'].alias("email"),
    col("operatingHours").getItem(0)['standardHours'].alias("operatingHours"),
    col("addresses").getItem(0).alias("address"),
    col("images").getItem(0).alias("images")
)
# Select only required columns
df_park = df_park_exp.select(
    col("url"),
    col("fullname"),
    col("parkCode").alias("park_code"),
    col("latitude"),
    col("longitude"),
    col("weatherInfo").alias("weather_info"),
    col("description"),
    col("name"),
    col("designation"),
    col("phone_number"),
    col("email"),
    concat(lit("Monday "), col("operatingHours.monday"),
    lit(" Tuesday "), col("operatingHours.tuesday"),
    lit(" Wednesday "), col("operatingHours.wednesday"),
    lit(" Thursday "), col("operatingHours.thursday"),
    lit(" Friday "), col("operatingHours.friday"),
    lit(" Saturday "), col("operatingHours.saturday"),
    lit(" Sunday "), col("operatingHours.sunday")).alias("operatingHours"),
    col("address.line1").alias("address_line"),
    col("address.city").alias("city"), 
    col("address.stateCode").alias("state"),
    col("address.postalCode").alias("postal_code"),
    col("images.url").alias("images")
    )


display(df_park)



# COMMAND ----------

df_park2 = df_park.select(
    [
        when((col(c) == "") | (col(c).isNull()), lit("Data Not Available"))
        .otherwise(col(c))
        .alias(c)
        for c in df_park.columns
    ]
)

display(df_park2)


# COMMAND ----------

thingstodo_schema = StructType([
    StructField("url", StringType(), True),
    StructField("title", StringType(), True),
    StructField("shortDescription", StringType(), True),
    StructField("longDescription", StringType(), True),
    StructField("doFeesApply", StringType(), True),
    StructField("relatedParks", ArrayType(
        StructType([
            StructField("parkCode", StringType(), True)
        ])
    ), True),
    StructField("images", ArrayType(
        StructType([
            StructField("url", StringType(), True)
        ])
    ), True)
])

df_thingstodo1 = spark.createDataFrame(thingstodo, thingstodo_schema)

df_thingstodo_exp = df_thingstodo1.select(
    col("url"),
    col("title"),
    col("shortDescription"),
    col("longDescription"),
    col("doFeesApply"),
    explode(col("relatedParks")).alias("park"),
    col("images").getItem(0).alias("images")
)
# Select only required columns
df_thingstodo = df_thingstodo_exp.select(
    md5(concat(col('park.parkCode'), col('title'),col('shortDescription'))).alias('thingstodo_id'),
    col("url"),
    col("title"),
    col("shortDescription"),
    col("longDescription"),
    col("doFeesApply").cast(BooleanType()),
    col("park.parkCode").alias("park_code"),
    col("images.url").alias("images")
)

display(df_thingstodo)

# COMMAND ----------

topics_schema = StructType([
    StructField("name", StringType(), True),
    StructField("parks", ArrayType(
        StructType([
            StructField("parkCode", StringType(), True)
        ])
    ), True)
])

df_topics1 = spark.createDataFrame(topics, topics_schema)

df_topics_exp = df_topics1.select(
    col("name"),
    explode(col("parks")).alias("park")
)
# Select only required columns
df_topics = df_topics_exp.select(
    md5(concat(col('park.parkCode'), col('name'))).alias('topics_id'),
    col("name"),
    col("park.parkCode").alias("park_code"),
)

display(df_topics)

# COMMAND ----------

spark = SparkSession.builder.getOrCreate()

# Correct path format for Databricks
file_path = "/Workspace/Users/ssrinivas9210@sdsu.edu/nps_seasons_long.xlsx"
# Read Excel
pdf = pd.read_excel(file_path, engine='openpyxl')

# Convert to Spark DataFrame
df_seasons = spark.createDataFrame(pdf)

df_seasons = df_seasons.select(
    col("type_of_season"),
    col("park_code"),
    col("Limited / partial").alias("limited").cast(IntegerType()),
    col("Not ideal / mostly closed").alias("closed").cast(IntegerType()),
    col("Good season").alias("good").cast(IntegerType())
)

display(df_seasons)

# COMMAND ----------

spark = SparkSession.builder.getOrCreate()

# Correct path format for Databricks
file_path = "/Workspace/Users/ssrinivas9210@sdsu.edu/nps_474_synthetic_use_stats.xlsx"
# Read Excel
pdf = pd.read_excel(file_path, engine='openpyxl')

# Convert to Spark DataFrame
df_stats = spark.createDataFrame(pdf)

display(df_stats)

# COMMAND ----------

df_tours,df_parkinglot,df_park,df_thingstodo,df_topics,df_seasons,df_stats

# COMMAND ----------

spark.conf.get("spark.databricks.clusterUsageTags.driverPublicDns")

# COMMAND ----------

hostname = "national-parks.database.windows.net"
username = "national-parks"
password = "InsightCrew#123"

database = "national-parks"
port = 1433
jdbcUrl = "jdbc:sqlserver://{0}:{1};database={2};".format(hostname, port, database)

# COMMAND ----------


df_tours.write \
    .format("jdbc") \
    .option("url", jdbcUrl) \
    .option("dbtable", "tours") \
    .option("user", username) \
    .option("password", password) \
    .mode("overwrite") \
    .save()

df_parkinglot.write \
    .format("jdbc") \
    .option("url", jdbcUrl) \
    .option("dbtable", "parking") \
    .option("user", username) \
    .option("password", password) \
    .mode("overwrite") \
    .save()

df_park2.write \
    .format("jdbc") \
    .option("url", jdbcUrl) \
    .option("dbtable", "park") \
    .option("user", username) \
    .option("password", password) \
    .mode("overwrite") \
    .save()

df_thingstodo.write \
    .format("jdbc") \
    .option("url", jdbcUrl) \
    .option("dbtable", "thingstodo") \
    .option("user", username) \
    .option("password", password) \
    .mode("overwrite") \
    .save()

df_topics.write \
    .format("jdbc") \
    .option("url", jdbcUrl) \
    .option("dbtable", "topics") \
    .option("user", username) \
    .option("password", password) \
    .mode("overwrite") \
    .save()

df_seasons.write \
    .format("jdbc") \
    .option("url", jdbcUrl) \
    .option("dbtable", "seasons") \
    .option("user", username) \
    .option("password", password) \
    .mode("overwrite") \
    .save()

# df_stats.write \
#     .format("jdbc") \
#     .option("url", jdbcUrl) \
#     .option("dbtable", "stats") \
#     .option("user", username) \
#     .option("password", password) \
#     .mode("overwrite") \
#     .save()

# COMMAND ----------

df_parkinglot.write \
    .format("jdbc") \
    .option("url", jdbcUrl) \
    .option("dbtable", "parking") \
    .option("user", username) \
    .option("password", password) \
    .mode("overwrite") \
    .save()

# COMMAND ----------

