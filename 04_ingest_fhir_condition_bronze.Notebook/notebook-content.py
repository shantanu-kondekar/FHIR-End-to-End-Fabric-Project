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

# API connectivity
import requests
# JSON processing
import json
# Date and time management
from datetime import datetime, timezone, timedelta

# File and folder operations
import os

import notebookutils

# Execution control
import time
from pyspark.sql import functions as F

print("All required libraries imported successfully!")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Watermark file configuration
watermark_path = "Files/Control/Condition_watermark.json"
initial_watermark = "2026-11-25T00:00:00Z"

# Create the watermark file only for the first run.
# Never reset an existing watermark when rerunning the notebook.
notebookutils.fs.mkdirs("Files/Control")

if not notebookutils.fs.exists(watermark_path):
    watermark_data = {
        "resource": "Condition",
        "last_successful_watermark": initial_watermark
    }
    notebookutils.fs.put(
        watermark_path,
        json.dumps(watermark_data, indent=4),
        True
    )
    print("Initial watermark file created:", watermark_data)
else:
    print("Existing watermark file found. It will be preserved.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Read the last successful watermark from Lakehouse Files
watermark_content = notebookutils.fs.head(watermark_path)
watermark_data = json.loads(watermark_content)

last_successful_watermark = watermark_data["last_successful_watermark"]

# Calculate an incremental window with a 5-minute overlap.
# The overlap helps catch records updated around the previous run boundry.

#Convert text into a datetime object
watermark_datetime = datetime.fromisoformat(
    last_successful_watermark.replace("Z", "+00:00")
)
overlap = timedelta(minutes=5)
incremental_start = watermark_datetime - overlap

# Fix the upper boundary for this run so all pages use the same time window.
extraction_start_timestamp = datetime.now(timezone.utc)
incremental_end = extraction_start_timestamp

#Convert back to API format
incremental_start_str = incremental_start.strftime("%Y-%m-%dT%H:%M:%SZ")
incremental_end_str = incremental_end.strftime("%Y-%m-%dT%H:%M:%SZ")
extraction_timestamp = extraction_start_timestamp.isoformat()

print("Last successful watermark:", last_successful_watermark)
print("Incremental start:", incremental_start_str)
print("Incremental end:", incremental_end_str)
print("Extraction timestamp:", extraction_timestamp)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# FHIR API Configuration
BASE_URL = "https://hapi.fhir.org/baseR4"
RESOURCE_TYPE = "Condition"
API_URL = f"{BASE_URL}/{RESOURCE_TYPE}"

# FHIR supports repeated _lastUpdated parameters:
# ge = greater than or equal to; le = less than or equal to.
# Use a list of tuples so requests sends _lastUpdated twice.
params = [
    ("_lastUpdated", f"ge{incremental_start_str}"),
    ("_lastUpdated", f"le{incremental_end_str}"),
    ("_count", 500),
    ("_format", "json")
]

print("API URL:", API_URL)
print("Resource:", RESOURCE_TYPE)
print("Last successful watermark:", last_successful_watermark)
print("Incremental extraction window:", incremental_start_str, "to", incremental_end_str)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#First request to FHIR with the Start and End-time
response = requests.get(
    API_URL,
    params=params,
    headers={
        "Accept": "application/fhir+json"
    },
    timeout=60
)

print("HTTP Status:", response.status_code)

response.raise_for_status() #validate the status code, safety check

bundle = response.json()

print("Resource Type:", bundle.get("resourceType"))
print("Total Matching Records:", bundle.get("total"))
print("Records in Current Page:", len(bundle.get("entry", [])))

# Check whether another page exists
next_link = next(
    (
        link["url"]
        for link in bundle.get("link", [])
        if link.get("relation") == "next"
    ),
    None
)

print("Next Page Available:", next_link is not None)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Create a unique folder for this extraction run
run_id = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")

raw_folder = f"Files/Bronze/Raw/Condition/run_id={run_id}"


# Start with the initial API request
next_url = API_URL

page_number = 1
total_condition = 0

condition_records = []

session = requests.Session()

while next_url:

    # First page uses the search parameters.
    # Subsequent pages use the server-provided next URL.
    if page_number == 1:
        response = session.get(
            next_url,
            params=params,
            headers={"Accept": "application/fhir+json"},
            timeout=60
        )
    else:
        response = session.get(
            next_url,
            headers={"Accept": "application/fhir+json"},
            timeout=60
        )

    response.raise_for_status()

    bundle = response.json()

    # Validate the API response
    if bundle.get("resourceType") != "Bundle":
        raise ValueError("Unexpected API response: Bundle not received")

    if bundle.get("type") == "error":
        raise ValueError(f"FHIR API error: {bundle}")

    # Extract individual Condition resources
    entries = bundle.get("entry", [])
    page_condition_count = 0

    for entry in entries:

        resource = entry.get("resource")

        if resource and resource.get("resourceType") == "Condition":

            condition_records.append(
                {
                    "resource": resource,
                    "api_url_or_params": response.url
                }
            )

            page_condition_count += 1

    # Save the original response only when this page contains Condition records.
    if page_condition_count > 0:
        notebookutils.fs.mkdirs(raw_folder)

        raw_file_path = (
            f"{raw_folder}/condition_page_{page_number:04d}.json"
        )

        notebookutils.fs.put(
            raw_file_path,
            response.text,
            True
        )

    total_condition += page_condition_count

    print(
        f"Page {page_number}: "
        f"{page_condition_count} condition extracted"
    )

    # Find the next page URL
    next_url = next(
        (
            link["url"]
            for link in bundle.get("link", [])
            if link.get("relation") == "next"
        ),
        None
    )

    print("Next page available:", next_url is not None)

    page_number += 1

    time.sleep(0.2)

print("--------------------------------")
print("CONDITION EXTRACTION COMPLETED")
print("Total pages:", page_number - 1)
print("Total Condition:", total_condition)
print("Raw JSON folder:", raw_folder)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# List raw JSON files only when Condition records were extracted
if condition_records:
    saved_files = notebookutils.fs.ls(raw_folder)
    print("Raw JSON files saved:", len(saved_files))

    for file in saved_files:
        print("File: ", file.name, "| Size: ", file.size, "bytes")

    print("-" * 50)
    print("Condition records in files: ", len(condition_records))

    print("-" * 50)
    print("Sample Condition ID: ", condition_records[0]["resource"].get("id"))

    print("-" * 50)
    print("Resource Type: ", condition_records[0]["resource"].get("resourceType"))

else:
    print("No Condition records found for this extraction window.")
    print("No raw JSON files were created.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### Bronze Table
# ##### Prepare Condition records

# CELL ********************

# Convert extracted Condition resources into structured rows

data_saved_timestamp = datetime.now(timezone.utc).isoformat()
bronze_records = []

for item in condition_records:

    resource = item["resource"]
    record = resource.copy()

    # Required assignment metadata
    record["extraction_timestamp"] = extraction_timestamp
    record["api_url_or_params"] = item["api_url_or_params"]
    record["run_id"] = run_id
    
    # Additional versioning metadata
    record["data_saved_timestamp"] = data_saved_timestamp
    record["source_resource_id"] = resource.get("id")
    record["source_version_id"] = (
        resource.get("meta", {}).get("versionId")
    )
    record["source_last_updated"] = (
        resource.get("meta", {}).get("lastUpdated")
    )

    # Preserve original individual Condition JSON
    record["raw_resource_json"] = json.dumps(resource)

    bronze_records.append(
        json.dumps(record)
    )

print("Records prepared for Bronze:", len(bronze_records))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Convert JSON records into a Spark DataFrame

if bronze_records:  
    condition_df = spark.read.json(
        spark.sparkContext.parallelize(bronze_records)
    )

    print("Total rows:", condition_df.count())
    display(condition_df.limit(10))
    # print("Condition DataFrame Schema:")
    # condition_df.printSchema()

else:
    condition_df = None
    print("No Condition records to convert. Skipping Spark DataFrame creation.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Save only Condition source versions not already present in Bronze.
# This keeps append-style history while avoiding duplicates caused by the 5-minute overlap.
condition_table_name = "bronze_condition"

if condition_df is not None:
    if spark.catalog.tableExists(condition_table_name):
        existing_df = spark.table(condition_table_name).select(
        "id", "source_version_id"
        ).dropDuplicates()

        incoming = condition_df.alias("incoming")
        existing = existing_df.alias("existing")

        new_condition_df = incoming.join(
            existing,
            (incoming["id"] == existing["id"]) &
            (incoming["source_version_id"].eqNullSafe(existing["source_version_id"])),
            "left_anti"
        )
    else:
        new_condition_df = condition_df
        
    new_record_count = new_condition_df.count()
    print("New Condition versions to append:", new_record_count)

    if new_record_count > 0:
        (
            new_condition_df.write
            .format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .saveAsTable(condition_table_name)
        )
    else:
        print("No new Condition versions found. Bronze table remains unchanged.")

    print("Bronze Condition Delta table is ready.")
    print("Table:", condition_table_name)
    print("Incoming records:", condition_df.count())
    print("New versions appended:", new_record_count)

else:
    print("No Condition records in this extraction. Bronze write skipped.")
    if spark.catalog.tableExists(condition_table_name):
        print("Existing Bronze Condition table remains unchanged.")
    else:
        print("Bronze Condition table has not been created yet.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ###### Bronze Table Validation

# CELL ********************

if spark.catalog.tableExists("bronze_condition"):
    bronze_df = spark.read.table("bronze_condition")

    print("Total Records:", bronze_df.count())
    print("Total Distinct Condition ID:", bronze_df.select("id").distinct().count())

    print("Duplicate Condition Versions")

    (
        bronze_df
        .groupBy("id", "source_version_id")
        .count()
        .filter(F.col("count") > 1)
        .orderBy(F.desc("count"))
        .show(20, truncate=False)
    )
else:
    print("Bronze Condition table does not exist yet. No records have been loaded.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ###### Extraction History

# CELL ********************

if spark.catalog.tableExists("bronze_condition"):
    (
        bronze_df
        .groupBy("extraction_timestamp")
        .agg(
            F.count("*").alias("total_records"),
            F.countDistinct("id").alias("distinct_condition_id")
        )
        .orderBy(F.desc("extraction_timestamp"))
        .show(truncate=False)
    )
else:
    print("Bronze Condition table does not exist yet. No extraction history to display.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ##### Watermark management
# The watermark is initialized once, read at the start, and updated only after a successful Bronze load.


# CELL ********************

# Update the watermark only after extraction, Bronze write, and validation succeed.
# The next run starts from this fixed extraction window end (with a 5-minute overlap).
watermark_data["last_successful_watermark"] = incremental_end_str
watermark_data["last_successful_run_id"] = run_id
watermark_data["last_successful_extraction_timestamp"] = extraction_timestamp

notebookutils.fs.put(
    watermark_path,
    json.dumps(watermark_data, indent=4),
    True
)

print("Watermark updated successfully:")
print(watermark_data)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
