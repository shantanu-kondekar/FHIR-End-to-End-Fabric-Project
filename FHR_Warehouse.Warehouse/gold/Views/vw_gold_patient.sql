CREATE   VIEW gold.vw_gold_patient
AS
SELECT
    id AS patient_id,
    patient_name,
    gender,
    birth_date,
    active,
    deceased,
    silver_version,
    source_version_id,
    source_last_updated,
    valid_from
FROM [FHIR_Lakehouse].[dbo].[silver_patient]
WHERE is_current = 1;

GO