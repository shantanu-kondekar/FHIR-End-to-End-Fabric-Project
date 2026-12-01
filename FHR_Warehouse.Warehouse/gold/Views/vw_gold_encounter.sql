CREATE   VIEW gold.vw_gold_encounter
AS
SELECT
    id AS encounter_id,
    status AS encounter_status,
    class_code,
    class_display,
    encounter_type,
    patient_reference,
    patient_display,
    period_start,
    period_end,
    service_provider,
    service_provider_reference,
    discharge_disposition,
    silver_version,
    source_version_id,
    source_last_updated,
    valid_from
FROM [FHIR_Lakehouse].[dbo].[silver_encounter]
WHERE is_current = 1;

GO