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

BRONZE_TABLE = "bronze_encounter"
SILVER_TABLE = "silver_encounter"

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

# Inspect the source versions of Encounter.
# This helps us verify how the Encounter attributes changed between source versions.

display(
    bronze_df
    .filter(F.col("id") == "892279")
    .select(
        F.col("id"),
        F.col("status"),
        F.col("class.code").alias("class_code"),
        F.col("class.display").alias("class_display"),
        F.col("type")[0]["text"].alias("encounter_type"),
        F.col("subject.reference").alias("patient_reference"),
        F.col("subject.display").alias("patient_display"),
        F.col("period.start").alias("period_start"),
        F.col("period.end").alias("period_end"),
        F.col("serviceProvider.display").alias("service_provider"),
        F.col("serviceProvider.reference").alias("service_provider_reference"),
        F.col("hospitalization.dischargeDisposition.text").alias("discharge_disposition"),
        F.col("source_version_id"),
        F.col("source_last_updated")
    )
    .orderBy(F.to_timestamp("source_last_updated").asc())
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Flatten commonly used Encounter fields.

encounter_df = bronze_df.select(
    F.col("id"),
    F.col("status"),
    F.col("class.code").alias("class_code"),
    F.col("class.display").alias("class_display"),
    F.col("type")[0]["text"].alias("encounter_type"),
    F.col("subject.reference").alias("patient_reference"),
    F.col("subject.display").alias("patient_display"),
    F.col("period.start").alias("period_start"),
    F.col("period.end").alias("period_end"),
    F.col("serviceProvider.display").alias("service_provider"),
    F.col("serviceProvider.reference").alias("service_provider_reference"),
    F.col("hospitalization.dischargeDisposition.text").alias("discharge_disposition"),
    F.col("source_version_id"),
    F.col("source_last_updated")
)

# Keep records with the identifiers required for version tracking.
encounter_df = encounter_df.filter(
    F.col("id").isNotNull() &
    F.col("source_version_id").isNotNull()
)

print("Total records after selecting required columns:", encounter_df.count())

display(encounter_df.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# If the same Encounter and source version appear more than once,
# Keep one row per Encounter ID and source version.

dedup_window = Window.partitionBy("id", "source_version_id").orderBy(
    F.to_timestamp("source_last_updated").desc_nulls_last()
)

encounter_dedup_df = (
    encounter_df.filter(
        F.col("id").isNotNull() &
        F.col("source_version_id").isNotNull()
    )
    .withColumn("row_num", F.row_number().over(dedup_window))
    .filter(F.col("row_num") == 1)
    .drop("row_num")
)

print("Records after source-version deduplication:", encounter_dedup_df.count())
display(encounter_dedup_df.limit(10))
# display(encounter_dedup_df.filter(F.col("id") == "892279"))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# These are the attributes whose changes should create a new Silver version.
# Source version ID and source_last_updated are deliberately excluded from the hash.

hash_columns = [
    "status",
    "class_code",
    "class_display",
    "encounter_type",
    "patient_reference",
    "patient_display",
    "period_start",
    "period_end",
    "service_provider",
    "service_provider_reference",
    "discharge_disposition"
]

# Convert the selected attributes into a consistent JSON representation,
# then generate a SHA-256 hash.
encounter_hashed_df = encounter_dedup_df.withColumn(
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
    encounter_hashed_df
    .select("id", "source_version_id", "period_start", "period_end", "record_hash")
    .orderBy("id", F.to_timestamp("source_last_updated").asc())
    .limit(20)
)
# display(encounter_hashed_df.filter(F.col("id") == "892279"))



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Order each Encounter's source versions chronologically.

version_window = Window.partitionBy("id").orderBy(
    F.to_timestamp("source_last_updated").asc_nulls_last(),
    F.col("source_version_id").cast("long").asc_nulls_last(),
    F.col("source_version_id").asc()
)

comparison_df = (
    encounter_hashed_df
    .withColumn("previous_hash", F.lag("record_hash").over(version_window))
    .withColumn("version_order", F.row_number().over(version_window))
)

# Keep the first version and any subsequent version where business attributes changed.
changed_encounter_df = comparison_df.filter(
    (F.col("version_order") == 1) |
    (~F.col("record_hash").eqNullSafe(F.col("previous_hash")))
    )\
    .drop("previous_hash", "version_order")

print("Records after removing unchanged source versions:", changed_encounter_df.count())

display(
    changed_encounter_df
    .filter(F.col("id") == "892279")
    .select(
        "id",
        "source_version_id",
        "source_last_updated",
        "period_start",
        "period_end",
        "record_hash" 
        #"version_order"   
    )
    .orderBy(F.to_timestamp("source_last_updated").asc())
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Create a version number and validity period for each changed Encounter record.

silver_window = Window.partitionBy("id").orderBy(
    F.to_timestamp("source_last_updated").asc_nulls_last(),
    F.col("source_version_id").cast("long").asc_nulls_last(),
    F.col("source_version_id").asc()
)

silver_df = (
    changed_encounter_df
    .withColumn("silver_version", F.row_number().over(silver_window))
    .withColumn("valid_from", F.to_timestamp("source_last_updated"))
    .withColumn("valid_to", F.lead("valid_from").over(silver_window))
    .withColumn("is_current", F.col("valid_to").isNull())
    .withColumn("silver_processed_timestamp", F.current_timestamp())
    .select(
        "id",
        "silver_version",
        "status",
        "class_code",
        "class_display",
        "encounter_type",
        "patient_reference",
        "patient_display",
        "period_start",
        "period_end",
        "service_provider",
        "service_provider_reference",
        "discharge_disposition",
        "record_hash",
        "source_version_id",
        "source_last_updated",
        "valid_from",
        "valid_to",
        "is_current",
        "silver_processed_timestamp"
    )
)

print("Total Silver records:", silver_df.count())
display(silver_df.filter(F.col("id") == "892279").orderBy("silver_version"))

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
    .filter(F.col("id") == "892279")
    .select(
        "id",
        "source_version_id",
        "silver_version",
        "valid_from",
        "valid_to",
        "is_current"
    )
    .orderBy("silver_version")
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

# Every Encounter should have exactly one current record.

current_check_df = (
    silver_check_df
    .filter(F.col("is_current") == True)
    .groupBy("id")
    .count()
    .filter(F.col("count") != 1)
)

print("Encounters without exactly one current record:", current_check_df.count())
#display(current_check_df)

# Check for duplicate Encounter/Silver-version combinations.
duplicate_version_check_df = (
    silver_check_df
    .groupBy("id", "silver_version")
    .count()
    .filter(F.col("count") > 1)
)

print("Duplicate Encounter/Silver-version combinations:", duplicate_version_check_df.count())
#display(duplicate_version_check_df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
