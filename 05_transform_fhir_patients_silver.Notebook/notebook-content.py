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
#from delta.tables import DeltaTable 
#from datetime import datetime, timezone

print("Libraries imported successfully")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

BRONZE_TABLE = "bronze_patient"
SILVER_TABLE = "silver_patient"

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

#inspecting the patient with multiple versions
display(
    bronze_df
    .filter(F.col("id") == "892263")
    .select(
        "id",
        "name",
        "gender",
        "birthDate",
        "active",
        "deceasedBoolean",
        "source_version_id",
        "source_last_updated"
    )
    .orderBy(F.to_timestamp("source_last_updated").asc())
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Flatten commonly used Patient fields.
patient_df = bronze_df.select(
    F.col("id"),

    F.trim(
        F.concat_ws(
            " ",
            F.concat_ws(" ", F.col("name")[0]["given"]),
            F.col("name")[0]["family"]
        )
    ).alias("patient_name"),

    F.trim(F.col("gender")).alias("gender"),
    F.to_date(F.col("birthDate")).alias("birth_date"),
    F.col("active"),
    F.col("deceasedBoolean").alias("deceased"),
    F.col("source_version_id"),
    F.col("source_last_updated")
)

patient_df = patient_df.filter(
    F.col("id").isNotNull() &
    F.col("source_version_id").isNotNull()
)

print("Records after basic cleaning:", patient_df.count())
display(patient_df.limit(10))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#dedup logic based on id + source_version_id
dedup_window = Window.partitionBy(
    "id",
    "source_version_id"
).orderBy(
    F.to_timestamp("source_last_updated").desc()
)

patient_df = (
    patient_df
    .withColumn("row_num", F.row_number().over(dedup_window))
    .filter(F.col("row_num") == 1)
    .drop("row_num")
)

print("Records after deduplication:", patient_df.count())
display(patient_df.limit(10))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#Generate record hash
patient_df = patient_df.withColumn(
    "record_hash",
    F.sha2(
        F.to_json(
            F.struct(
                "patient_name",
                "gender",
                "birth_date",
                "active",
                "deceased"
            )
        ),
        256
    )
)

display(
    patient_df
    .filter(F.col("id") == "892263")
    .select(
        "id",
        "source_version_id",
        "source_last_updated",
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

version_window = Window.partitionBy("id").orderBy(
    F.to_timestamp("source_last_updated").asc_nulls_last(),
    F.col("source_version_id").cast("long").asc_nulls_last(),
)

comparison_df = (
    patient_df
    .withColumn(
        "previous_hash",
        F.lag("record_hash").over(version_window)
    )
    .withColumn(
        "version_order",
        F.row_number().over(version_window)
    )
)

changed_patient_df = comparison_df.filter(
    (F.col("version_order") == 1) |
    (~F.col("record_hash").eqNullSafe(F.col("previous_hash")))
)

print("Records after change detection:", changed_patient_df.count())

display(
    changed_patient_df
    .filter(F.col("id") == "892263")
    .orderBy("version_order")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#Apply SCD 2 logic
silver_window = Window.partitionBy("id").orderBy(
    F.to_timestamp("source_last_updated").asc(),
    F.col("source_version_id").asc()
)

silver_df = (
    changed_patient_df
    .withColumn(
        "silver_version",
        F.row_number().over(silver_window)
    )
    .withColumn(
        "valid_from",
        F.to_timestamp("source_last_updated")
    )
    .withColumn(
        "valid_to",
        F.lead("valid_from").over(silver_window)
    )
    .withColumn(
        "is_current",
        F.col("valid_to").isNull()
    )
    .withColumn(
        "silver_processed_timestamp",
        F.current_timestamp()
    )
    .select(
        "id",
        "patient_name",
        "gender",
        "birth_date",
        "active",
        "deceased",
        "source_version_id",
        "source_last_updated",
        "record_hash",
        "silver_version",
        "valid_from",
        "valid_to",
        "is_current",
        "silver_processed_timestamp"
    )
)

print("Total Silver records prepared:", silver_df.count())
display(silver_df.limit(10))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#Create Silver Delta Table
silver_df.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(SILVER_TABLE)

print(f"Silver table '{SILVER_TABLE}' refreshed successfully.")

silver_count = spark.read.table(SILVER_TABLE).count()
print("Total Silver records:", silver_count)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

silver_check_df = spark.read.table(SILVER_TABLE)

display(
    silver_check_df
    .filter(F.col("id") == "892263")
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

# MARKDOWN ********************

# ## Design notes
# 
# - **Bronze is incremental:** new and updated source versions are appended and **historical versions** must remain available.
# - **Silver is full refresh:** the complete Bronze history is transformed each time, and the Silver Delta table is overwritten with the reconstructed SCD Type 2 history.
# - **Change detection:** only the selected business attributes (`patient_name`, `gender`, `birth_date`, `active`, `deceased`) are included in the hash.
# - **Source version vs. Silver version:** `source_version_id` comes from FHIR; `silver_version` is generated by this transformation and counts meaningful business versions.
# - **No-change source versions:** if the tracked attributes have not changed, the source version is not represented as a separate Silver SCD version.

