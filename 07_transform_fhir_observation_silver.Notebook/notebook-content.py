# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "2592e3dd-df48-4968-b215-c0214a56e621",
# META       "default_lakehouse_name": "FHIR_Lakehouse",
# META       "default_lakehouse_workspace_id": "ec09ae34-2b20-41ee-bf5a-c32f04d177de",
# META       "known_lakehouses": [
# META         {
# META           "id": "2592e3dd-df48-4968-b215-c0214a56e621"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql.window import Window
# from delta.tables import DeltaTable 
# from datetime import datetime, timezone

print("Libraries imported successfully")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

BRONZE_TABLE = "bronze_observation"
SILVER_TABLE = "silver_observation"

print("Source Table : ", BRONZE_TABLE)
print("Target Table : ", SILVER_TABLE)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

if not spark.catalog.tableExists(BRONZE_TABLE):
    raise Exception("Bronze Table doesn't exists!")

bronze_df = spark.read.table(BRONZE_TABLE)

print("Total Bronze Records: ", bronze_df.count())

bronze_df.printSchema()

display(bronze_df.limit(5))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#Inspecting the source_version_id against all ID's
bronze_df.groupBy("id") \
    .agg(
        F.count("*").alias("total_records"),
        F.countDistinct("source_version_id").alias("distinct_source_versions")
    ) \
    .orderBy(F.desc("total_records")) \
    .show(10, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Inspect the source versions of Observation.
# This helps us verify how the Observation attributes changed between source versions.

display(
    bronze_df
    .filter(F.col("id").isin("886244", "892284"))
    .select(
        "id",
        "source_version_id",
        "source_last_updated",
        "status",
        F.col("code.text").alias("observation_name"),
        F.col("subject.reference").alias("patient_reference"),
        "effectiveDateTime",
        F.col("valueQuantity.value").alias("value_quantity"),
        F.col("valueQuantity.unit").alias("value_unit"),
        "valueString",
        "valueInteger",
        F.col("valueCodeableConcept.text").alias("value_concept")
    )
    .orderBy("id", F.to_timestamp("source_last_updated").asc())
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Flatten commonly used Observation fields.

observation_df = bronze_df.select(
    F.col("id"),
    F.col("status"),
    F.col("category")[0]["text"].alias("category"),
    F.col("category")[0]["coding"][0]["display"].alias("category_display"),
    F.col("code.text").alias("observation_name"),
    F.col("code.coding")[0]["code"].alias("observation_code"),
    F.col("code.coding")[0]["display"].alias("observation_code_display"),
    F.col("subject.reference").alias("patient_reference"),
    F.col("subject.display").alias("patient_display"),
    F.col("encounter.reference").alias("encounter_reference"),
    F.col("effectiveDateTime").alias("effective_datetime"),
    F.col("issued"),
    F.col("valueQuantity.value").alias("value_quantity"),
    F.col("valueQuantity.unit").alias("value_unit"),
    F.col("valueQuantity.code").alias("value_unit_code"),
    F.col("valueString").alias("value_string"),
    F.col("valueInteger").alias("value_integer"),
    F.col("valueDateTime").alias("value_datetime"),
    F.col("valueCodeableConcept.text").alias("value_concept"),
    F.col("dataAbsentReason.coding")[0]["display"].alias("data_absent_reason"),
    F.col("interpretation")[0]["text"].alias("interpretation"),
    F.col("performer")[0]["display"].alias("performer"),
    F.col("bodySite.text").alias("body_site"),
    F.col("method.text").alias("observation_method"),
    F.to_json("component").alias("component_json"),
    F.col("source_version_id"),
    F.col("source_last_updated")
).filter(
    F.col("id").isNotNull() &
    F.col("source_version_id").isNotNull()
)
# Keep records with the identifiers required for version tracking.

print("Total records after selecting required columns:", observation_df.count())


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Keep one row per Observation ID and source version.
dedup_window = Window.partitionBy("id", "source_version_id").orderBy(
    F.to_timestamp("source_last_updated").desc_nulls_last()
)

observation_dedup_df = (
    observation_df
    .withColumn("row_num", F.row_number().over(dedup_window))
    .filter(F.col("row_num") == 1)
    .drop("row_num")
)

print("Records after deduplication:", observation_dedup_df.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Order each Observation's source versions chronologically.

hash_columns = [
    "status",
    "category",
    "category_display",
    "observation_name",
    "observation_code",
    "observation_code_display",
    "patient_reference",
    "patient_display",
    "encounter_reference",
    "effective_datetime",
    "issued",
    "value_quantity",
    "value_unit",
    "value_unit_code",
    "value_string",
    "value_integer",
    "value_datetime",
    "value_concept",
    "data_absent_reason",
    "interpretation",
    "performer",
    "body_site",
    "observation_method",
    "component_json",
]

observation_hashed_df = observation_dedup_df.withColumn(
    "record_hash",
    F.sha2(
        F.to_json(
            F.struct(*[F.col(column) for column in hash_columns]),
            options={"ignoreNullFields": "false"}
        ),
        256
    )
)

display(
    observation_hashed_df
    .select(
        "id",
        "source_version_id",
        "source_last_updated",
        "value_quantity",
        "value_unit",
        "value_string",
        "record_hash"
    )
    .filter(F.col("id").isin("886244", "892284"))
    .orderBy("id", F.to_timestamp("source_last_updated").asc())
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Arrange source versions in chronological order for each Observation.
version_window = Window.partitionBy("id").orderBy(
    F.to_timestamp("source_last_updated").asc_nulls_last(),
    F.col("source_version_id").cast("long").asc_nulls_last(),
    F.col("source_version_id").asc()
)

comparison_df = (
    observation_hashed_df
    .withColumn("previous_hash", F.lag("record_hash").over(version_window))
    .withColumn("version_order", F.row_number().over(version_window))
)

# Keep the first version and any later version whose business attributes changed.
changed_observation_df = comparison_df.filter(
    (F.col("version_order") == 1) |
    (~F.col("record_hash").eqNullSafe(F.col("previous_hash")))
).drop("previous_hash", "version_order")

print("Records after change detection:", changed_observation_df.count())

display(
    changed_observation_df
    .filter(F.col("id").isin("886244", "892284"))
    .select(
        "id",
        "source_version_id",
        "source_last_updated",
        "value_quantity",
        "value_unit",
        "value_string",
        "record_hash"
    )
    .orderBy("id", F.to_timestamp("source_last_updated").asc())
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Create a new Silver version only for each meaningful business state.
silver_window = Window.partitionBy("id").orderBy(
    F.to_timestamp("source_last_updated").asc_nulls_last(),
    F.col("source_version_id").cast("long").asc_nulls_last(),
    F.col("source_version_id").asc()
)

silver_df = (
    changed_observation_df
    .withColumn("silver_version", F.row_number().over(silver_window))
    .withColumn("valid_from", F.to_timestamp("source_last_updated"))
    .withColumn("valid_to", F.lead("valid_from").over(silver_window))
    .withColumn("is_current", F.col("valid_to").isNull())
    .withColumn("silver_processed_timestamp", F.current_timestamp())
    .select(
        "id",
        "silver_version",
        "status",
        "category",
        "category_display",
        "observation_name",
        "observation_code",
        "observation_code_display",
        "patient_reference",
        "patient_display",
        "encounter_reference",
        "effective_datetime",
        "issued",
        "value_quantity",
        "value_unit",
        "value_unit_code",
        "value_string",
        "value_integer",
        "value_datetime",
        "value_concept",
        "data_absent_reason",
        "interpretation",
        "performer",
        "body_site",
        "observation_method",
        "component_json",
        "record_hash",
        "source_version_id",
        "source_last_updated",
        "valid_from",
        "valid_to",
        "is_current",
        "silver_processed_timestamp"
    )
)

print("Total Observation Silver records:", silver_df.count())
display(
    silver_df
    .filter(F.col("id").isin("886244", "892284"))
    .orderBy("id", "silver_version")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Full refresh: rebuild Silver from the complete version history retained in Bronze.

silver_df.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(SILVER_TABLE)

print(f"Silver table '{SILVER_TABLE}' created/refreshed successfully.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

silver_check_df = spark.read.table(SILVER_TABLE)

display(
    silver_check_df
    .filter(F.col("id").isin("886244", "892284"))
    .select(
        "id",
        "source_version_id",
        "silver_version",
        "valid_from",
        "valid_to",
        "is_current"
    )
    .orderBy("id")
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

silver_check_df.groupBy("is_current").count().show()

print("Total Encounters:", silver_check_df.select("id").distinct().count())
print("Current records:", silver_check_df.filter(F.col("is_current") == True).count())
print("Historical records:", silver_check_df.filter(F.col("is_current") == False).count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Every Observation should have exactly one current record.

current_check_df = (
    silver_check_df
    .filter(F.col("is_current") == True)
    .groupBy("id")
    .count()
    .filter(F.col("count") != 1)
)

print("Observation without exactly one current record:", current_check_df.count())
display(current_check_df)

# Check for duplicate Observation/Silver-version combinations.
duplicate_version_check_df = (
    silver_check_df
    .groupBy("id", "silver_version")
    .count()
    .filter(F.col("count") > 1)
)

print("Duplicate Observation/Silver-version combinations:", duplicate_version_check_df.count())
display(duplicate_version_check_df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
