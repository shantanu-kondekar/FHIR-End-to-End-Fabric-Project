# FHIR-End-to-End-Fabric-Project
End-to-end FHIR data engineering solution using Microsoft Fabric, Spark notebooks, medallion architecture and SCD Type 2.
FHIR End-to-End Data Engineering Project using Microsoft Fabric

About the Project

This is an end-to-end data engineering project built using Microsoft Fabric and the public HAPI FHIR R4 API.

The goal was to build a complete data pipeline to ingest healthcare data, transform it, maintain historical changes and prepare it for reporting.

Data Source

The project uses the public "HAPI FHIR R4 API" (https://hapi.fhir.org/baseR4/swagger-ui/) to extract the following resources:

- Patient
- Encounter
- Observation
- Condition

Architecture

The solution follows the Medallion Architecture:

Raw → Bronze → Silver → Gold

- Raw: Stores the original API responses in JSON format.
- Bronze: Stores ingested data in Delta tables along with extraction metadata.
- Silver: Cleans and transforms the data, removes duplicates and maintains historical changes using SCD Type 2.
- Gold: Contains SQL views created in Fabric Warehouse for reporting and analytics.

Implementation

A total of eight Spark notebooks are used for ingestion and transformation.

Some of the key implementations include:

- Incremental data extraction using the FHIR "_lastUpdated" parameter.
- API pagination to retrieve records.
- Delta tables for storing Bronze and Silver data.
- SHA-256 hashing to identify changes in business attributes.
- SCD Type 2 to maintain historical records.
- SQL views for accessing current records in the Gold layer.

Pipeline Orchestration

A single Fabric Data Pipeline orchestrates all eight notebooks in sequence:

Patient → Encounter → Observation → Condition

Each resource goes through Bronze ingestion followed by Silver transformation. Retry settings are configured to handle temporary execution failures.

Technologies Used

- Microsoft Fabric
- PySpark
- Python
- SQL
- Delta Lake
- Fabric Lakehouse and Warehouse
- Fabric Data Pipelines
- GitHub

Repository Structure

The repository contains:

- 4 Bronze ingestion notebooks
- 4 Silver transformation notebooks
- Fabric Lakehouse definition
- Fabric Warehouse definition
- Data Pipeline definition
- Project documentation

Running the Project

The notebooks and pipeline can be imported into a Microsoft Fabric workspace connected to a Lakehouse and Warehouse.

Run the master pipeline to execute the complete ingestion and transformation process.

Documentation

Detailed project implementation, architecture and execution screenshots are available in the "Documentation" folder.

---

Author: Shantanu Kondekar
