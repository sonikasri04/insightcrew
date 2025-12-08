# Databricks notebook source
import requests, json, pandas
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    ArrayType,
    MapType,
    BooleanType,
    FloatType
)
from pyspark.sql.functions import explode, col, md5, concat, when, lit, to_date, round
from dotenv import load_dotenv
import os

# Load environment variables from .env
load_dotenv()

# COMMAND ----------

base_url = "https://developer.nps.gov/api/v1"
headers = {"X-Api-Key": os.getenv("NPS_API_KEY")}

# COMMAND ----------

def get_api(rel_url):
    limit = requests.get(base_url + rel_url, headers=headers).json()["total"]
    return requests.get(base_url + rel_url + f"?limit={limit}", headers=headers).json()[
        "data"
    ]

# COMMAND ----------

activities = get_api("/activities/parks")
amenities_parksplaces = get_api("/amenities/parksplaces")
amenities_parksvisitorcenters = get_api("/amenities/parksvisitorcenters")
campgrounds = get_api("/campgrounds")
feespasses = get_api("/feespasses")

# COMMAND ----------

schema_activities = StructType(
    [
        StructField("id", StringType(), True),
        StructField("name", StringType(), True),
        StructField("parks", ArrayType(MapType(StringType(), StringType())), True),
    ]
)

# COMMAND ----------

df_activities = spark.createDataFrame(activities, schema_activities)

# COMMAND ----------

final_activities = df_activities.select("name", explode("parks").alias("park")).select(
    md5(concat(col("park.parkCode"), col("name"))).alias("activity_id"),
    col("park.parkCode").alias("park_code"),
    "name",
)

# COMMAND ----------

element_schema = StructType(
    [
        StructField("id", StringType(), True),
        StructField("name", StringType(), True),
        StructField(
            "parks",
            ArrayType(
                StructType(
                    [
                        StructField("parkCode", StringType(), True),
                        StructField(
                            "places",
                            ArrayType(
                                StructType(
                                    [
                                        StructField("title", StringType(), True),
                                        StructField("url", StringType(), True),
                                    ]
                                )
                            ),
                            True,
                        ),
                    ]
                )
            ),
            True,
        ),
    ]
)

schema_parksplaces = ArrayType(element_schema, True)

# COMMAND ----------

df_parksplaces = spark.createDataFrame(amenities_parksplaces, schema_parksplaces)

# COMMAND ----------

final_parksplaces = (
    df_parksplaces.select(explode("value").alias("value"))
    .select("value.name", explode("value.parks").alias("parks"))
    .select(
        "name",
        col("parks.parkCode").alias("park_code"),
        explode("parks.places").alias("places"),
    )
    .select(
        md5(
            concat(
                col("name"), col("park_code"), col("places.title"), col("places.url")
            )
        ).alias("parksplaces_id"),
        col("name"),
        "park_code",
        col("places.title").alias("location"),
        col("places.url"),
    )
)

# COMMAND ----------

element_schema = StructType(
    [
        StructField("id", StringType(), True),
        StructField("name", StringType(), True),
        StructField(
            "parks",
            ArrayType(
                StructType(
                    [
                        StructField("parkCode", StringType(), True),
                        StructField(
                            "visitorcenters",
                            ArrayType(
                                StructType(
                                    [
                                        StructField("name", StringType(), True),
                                        StructField("url", StringType(), True),
                                    ]
                                )
                            ),
                            True,
                        ),
                    ]
                )
            ),
            True,
        ),
    ]
)

schema_parksvisitorcenters = ArrayType(element_schema, True)

# COMMAND ----------

df_parksvisitorcenters = spark.createDataFrame(amenities_parksvisitorcenters, schema_parksvisitorcenters)

# COMMAND ----------

final_parksvisitorcenters = (
    df_parksvisitorcenters.select(explode("value").alias("value"))
    .select("value.name", explode("value.parks").alias("parks"))
    .select(
        "name",
        col("parks.parkCode").alias("park_code"),
        explode("parks.visitorcenters").alias("visitorcenters"),
    )
    .select(
        md5(
            concat(
                col("name"),
                col("park_code"),
                col("visitorcenters.name"),
                col("visitorcenters.url"),
            )
        ).alias("visitorcenters_id"),
        col("name"),
        "park_code",
        col("visitorcenters.name").alias("location"),
        col("visitorcenters.url"),
    )
)

# COMMAND ----------

final_amenities = final_parksplaces.union(final_parksvisitorcenters).dropDuplicates()

# COMMAND ----------

schema_campgrounds = StructType(
    [
        StructField("name", StringType(), True),
        StructField("parkCode", StringType(), True),
        StructField(
            "fees",
            ArrayType(
                StructType(
                    [
                        StructField("cost", StringType(), True),
                        StructField("title", StringType(), True),
                    ]
                )
            ),
            True,
        ),
        StructField(
            "images",
            ArrayType(
                StructType(
                    [
                        StructField("url", StringType(), True),
                    ]
                )
            ),
            True,
        ),
        StructField("campsites", MapType(StringType(), StringType())),
    ]
)

# COMMAND ----------

df_campgrounds = spark.createDataFrame(campgrounds, schema_campgrounds)

# COMMAND ----------

final_campgrounds = df_campgrounds.select(
    "name",
    col("parkCode").alias("park_code"),
    explode("fees").alias("fees"),
    col("images").getItem(0).url.alias("images"),
    col("campsites.totalSites"),
).select(
    md5(
        concat(col("name"), col("park_code"), col("fees.cost"), col("fees.title"))
    ).alias("campgrounds_id"),
    "name",
    "park_code",
    col("fees.cost").cast("float").alias("cost"),
    "fees.title",
    col("images"),
).dropDuplicates()

# COMMAND ----------

schema_feespasses = StructType(
    [
        StructField("parkCode", StringType(), True),
        StructField("isFeeFreePark", BooleanType(), True),
        StructField("isParkingFeePossible", BooleanType(), True),
        StructField(
            "fees",
            ArrayType(
                StructType(
                    [
                        StructField("entranceFeeType", StringType(), True),
                        StructField("cost", StringType(), True),
                    ]
                )
            ),
            True,
        ),
        StructField(
            "passes",
            ArrayType(
                StructType(
                    [
                        StructField("category", StringType(), True),
                        StructField("cost", StringType(), True),
                    ]
                )
            ),
            True,
        ),
    ]
)

# COMMAND ----------

df_feespasses = spark.createDataFrame(feespasses, schema_feespasses)

# COMMAND ----------

final_feespasses = df_feespasses.select(
    col("parkCode").alias("park_code"),
    col("isFeeFreePark").alias("is_entry_free"),
    col("isParkingFeePossible").alias("is_parking_free"),
    explode("fees").alias("fees"),
    explode("passes").alias("passes"),
).select(
    md5(
        concat(
            col("park_code"),
            col("is_entry_free"),
            col("is_parking_free"),
            col("fees.entranceFeeType"),
            col("fees.cost"),
            col("passes.category"),
            col("passes.cost"),
        )
    ).alias("feespasses_id"),
    "park_code",
    "is_entry_free",
    "is_parking_free",
    col("fees.entranceFeeType").alias("entrance_fee_type"),
    col("fees.cost").cast("float").alias("entry_fee"),
    col("passes.category").alias("pass_type"),
    col("passes.cost").cast("float").alias("pass_cost"),
).dropDuplicates()

# COMMAND ----------

df_parks_by_state = spark.createDataFrame(pandas.read_csv("/Workspace/Users/aramesh1060@sdsu.edu/data/National Park by State.csv"))

# COMMAND ----------

final_parks_by_state = df_parks_by_state.select(
    [
        when(col(c) == '—', lit(0)).otherwise(col(c)).alias(c)
        for c in df_parks_by_state.columns
    ]
).select(
    col("state_code"),
    col("state"),
    col("total_parks").cast("int").alias("total_parks"),
    col("exclusive_parks").cast("int").alias("exclusive_parks"),
    col("shared_parks").cast("int").alias("shared_parks"),
)

# COMMAND ----------

park_stats = pandas.read_csv("/Workspace/Users/aramesh1060@sdsu.edu/data/Park Stats.csv")

# COMMAND ----------

df_park_stats = spark.createDataFrame(park_stats).drop("park_name")

# COMMAND ----------

final_park_stats = df_park_stats.select(
    md5(concat(col("year"), col("park_code"))).alias("stats_id"),
    to_date(concat(col("year").cast("string"), lit("-01"), lit("-01"))).alias("year"),
    col("park_code"),
    col("backcountry_overnights"),
    col("concessioner_camping"),
    col("concessioner_lodging"),
    col("misc_overnights"),
    round(col("non_recreational_hours")/60, 2).alias("non_recreational_hours"),
    col("non_recreational_overnights"),
    col("non_recreational_visits"),
    round(col("recreational_hours")/60, 2).alias("recreational_hours"),
    col("recreational_visits"),
    col("rv_overnights"),
    col("tent_overnights"),
).fillna(0)

# COMMAND ----------

display(final_park_stats.groupBy("stats_id").count())

# COMMAND ----------

hostname = "national-parks.database.windows.net"
username = "national-parks"
password = "InsightCrew#123"

database = "national-parks"
port = 1433
jdbcUrl = "jdbc:sqlserver://{0}:{1};database={2};".format(hostname, port, database)

# COMMAND ----------

# MAGIC %skip
# MAGIC final_activities.write \
# MAGIC     .format("jdbc") \
# MAGIC     .option("url", jdbcUrl) \
# MAGIC     .option("dbtable", "activities") \
# MAGIC     .option("user", username) \
# MAGIC     .option("password", password) \
# MAGIC     .mode("overwrite") \
# MAGIC     .save()
# MAGIC
# MAGIC final_amenities.write \
# MAGIC     .format("jdbc") \
# MAGIC     .option("url", jdbcUrl) \
# MAGIC     .option("dbtable", "amenities") \
# MAGIC     .option("user", username) \
# MAGIC     .option("password", password) \
# MAGIC     .mode("overwrite") \
# MAGIC     .save()
# MAGIC
# MAGIC final_campgrounds.write \
# MAGIC     .format("jdbc") \
# MAGIC     .option("url", jdbcUrl) \
# MAGIC     .option("dbtable", "campgrounds") \
# MAGIC     .option("user", username) \
# MAGIC     .option("password", password) \
# MAGIC     .mode("overwrite") \
# MAGIC     .save()
# MAGIC
# MAGIC final_feespasses.write \
# MAGIC     .format("jdbc") \
# MAGIC     .option("url", jdbcUrl) \
# MAGIC     .option("dbtable", "feespasses") \
# MAGIC     .option("user", username) \
# MAGIC     .option("password", password) \
# MAGIC     .mode("overwrite") \
# MAGIC     .save()
# MAGIC
# MAGIC final_parks_by_state.write \
# MAGIC     .format("jdbc") \
# MAGIC     .option("url", jdbcUrl) \
# MAGIC     .option("dbtable", "parksbystate") \
# MAGIC     .option("user", username) \
# MAGIC     .option("password", password) \
# MAGIC     .mode("overwrite") \
# MAGIC     .save()
# MAGIC
# MAGIC final_park_stats.write \
# MAGIC     .format("jdbc") \
# MAGIC     .option("url", jdbcUrl) \
# MAGIC     .option("dbtable", "stats") \
# MAGIC     .option("user", username) \
# MAGIC     .option("password", password) \
# MAGIC     .mode("overwrite") \
# MAGIC     .save()