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

BRONZE_TABLE = "bronze_condition"
SILVER_TABLE = "silver_condition"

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

# Inspect the source versions of Condition.
# This helps us verify how the Condition attributes changed between source versions.
display(
    bronze_df
    .filter(F.col("id") == "892282")
    .select(
        "id",
        "source_version_id",
        "source_last_updated",
        F.col("clinicalStatus.text").alias("clinical_status"),
        F.col("verificationStatus.text").alias("verification_status"),
        F.col("code.text").alias("condition_name"),
        F.col("subject.reference").alias("patient_reference"),
        "onsetDateTime",
        "abatementDateTime",
        "recordedDate",
        F.col("severity.text").alias("severity")
    )
    .orderBy(F.to_timestamp("source_last_updated").asc())
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Flatten commonly used Condition fields.

condition_df = bronze_df.select(
    F.col("id"),
    F.col("clinicalStatus.text").alias("clinical_status"),
    F.col("clinicalStatus.coding")[0]["code"].alias("clinical_status_code"),
    F.col("verificationStatus.text").alias("verification_status"),
    F.col("verificationStatus.coding")[0]["code"].alias("verification_status_code"),
    F.col("category")[0]["text"].alias("category"),
    F.col("category")[0]["coding"][0]["display"].alias("category_display"),
    F.col("severity.text").alias("severity"),
    F.col("severity.coding")[0]["display"].alias("severity_display"),
    F.col("code.text").alias("condition_name"),
    F.col("code.coding")[0]["code"].alias("condition_code"),
    F.col("code.coding")[0]["display"].alias("condition_code_display"),
    F.col("subject.reference").alias("patient_reference"),
    F.col("subject.display").alias("patient_display"),
    F.col("encounter.reference").alias("encounter_reference"),
    F.col("onsetDateTime").alias("onset_datetime"),
    F.col("onsetAge.value").alias("onset_age"),
    F.col("abatementDateTime").alias("abatement_datetime"),
    F.col("recordedDate").alias("recorded_date"),
    F.col("recorder.reference").alias("recorder_reference"),
    F.col("asserter.reference").alias("asserter_reference"),
    F.to_json("bodySite").alias("body_site_json"),
    F.to_json("evidence").alias("evidence_json"),
    F.to_json("identifier").alias("identifier_json"),
    F.to_json("note").alias("note_json"),
    F.col("source_version_id"),
    F.col("source_last_updated")
).filter(
    F.col("id").isNotNull() &
    F.col("source_version_id").isNotNull()
)

print("Records after selecting required attributes:", condition_df.count())
display(condition_df.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Keep one row per Condition ID and source version.
dedup_window = Window.partitionBy("id", "source_version_id").orderBy(
    F.to_timestamp("source_last_updated").desc_nulls_last()
)

condition_dedup_df = (
    condition_df
    .withColumn("row_num", F.row_number().over(dedup_window))
    .filter(F.col("row_num") == 1)
    .drop("row_num")
)

print("Records after deduplication:", condition_dedup_df.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Source version metadata is excluded from the hash.
# The hash represents the clinical/business content of the Condition.

hash_columns = [
    "clinical_status",
    "clinical_status_code",
    "verification_status",
    "verification_status_code",
    "category",
    "category_display",
    "severity",
    "severity_display",
    "condition_name",
    "condition_code",
    "condition_code_display",
    "patient_reference",
    "patient_display",
    "encounter_reference",
    "onset_datetime",
    "onset_age",
    "abatement_datetime",
    "recorded_date",
    "recorder_reference",
    "asserter_reference",
    "body_site_json",
    "evidence_json",
    "identifier_json",
    "note_json"
]

condition_hashed_df = condition_dedup_df.withColumn(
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
    condition_hashed_df
    .filter(F.col("id") == "892282")
    .select(
        "id",
        "source_version_id",
        "source_last_updated",
        "clinical_status",
        "verification_status",
        "condition_name",
        "onset_datetime",
        "recorded_date",
        "record_hash"
    )
    .orderBy(F.to_timestamp("source_last_updated").asc())
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Arrange source versions in chronological order for each Condition.
version_window = Window.partitionBy("id").orderBy(
    F.to_timestamp("source_last_updated").asc_nulls_last(),
    F.col("source_version_id").cast("long").asc_nulls_last(),
    F.col("source_version_id").asc()
)

comparison_df = (
    condition_hashed_df
    .withColumn("previous_hash", F.lag("record_hash").over(version_window))
    .withColumn("version_order", F.row_number().over(version_window))
)

# Keep the first version and later versions where business attributes changed.
changed_condition_df = comparison_df.filter(
    (F.col("version_order") == 1) |
    (~F.col("record_hash").eqNullSafe(F.col("previous_hash")))
).drop("previous_hash", "version_order")

print("Records after change detection:", changed_condition_df.count())

display(
    changed_condition_df
    .filter(F.col("id") == "892282")
    .select(
        "id",
        "source_version_id",
        "source_last_updated",
        "clinical_status",
        "verification_status",
        "condition_name",
        "onset_datetime",
        "record_hash"
    )
    .orderBy(F.to_timestamp("source_last_updated").asc())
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
    changed_condition_df
    .withColumn("silver_version", F.row_number().over(silver_window))
    .withColumn("valid_from", F.to_timestamp("source_last_updated"))
    .withColumn("valid_to", F.lead("valid_from").over(silver_window))
    .withColumn("is_current", F.col("valid_to").isNull())
    .withColumn("silver_processed_timestamp", F.current_timestamp())
    .select(
        "id",
        "silver_version",
        "clinical_status",
        "clinical_status_code",
        "verification_status",
        "verification_status_code",
        "category",
        "category_display",
        "severity",
        "severity_display",
        "condition_name",
        "condition_code",
        "condition_code_display",
        "patient_reference",
        "patient_display",
        "encounter_reference",
        "onset_datetime",
        "onset_age",
        "abatement_datetime",
        "recorded_date",
        "recorder_reference",
        "asserter_reference",
        "body_site_json",
        "evidence_json",
        "identifier_json",
        "note_json",
        "record_hash",
        "source_version_id",
        "source_last_updated",
        "valid_from",
        "valid_to",
        "is_current",
        "silver_processed_timestamp"
    )
)

print("Total Condition Silver records:", silver_df.count())
display(
    silver_df
    .filter(F.col("id") == "892282")
    .orderBy("silver_version")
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
    .filter(F.col("id") == "892282")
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

# Every Condition should have exactly one current record.
current_count_check = (
    silver_check_df
    .filter(F.col("is_current") == True)
    .groupBy("id")
    .count()
    .filter(F.col("count") != 1)
)

print(
    "Conditions without exactly one current record:",
    current_count_check.count()
)

# A given Condition/Silver version should be unique.
duplicate_version_check = (
    silver_check_df
    .groupBy("id", "silver_version")
    .count()
    .filter(F.col("count") > 1)
)

print(
    "Duplicate Condition/Silver-version combinations:",
    duplicate_version_check.count()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
