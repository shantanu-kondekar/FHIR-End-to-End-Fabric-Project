CREATE   VIEW gold.vw_gold_condition
AS
SELECT
    id AS condition_id,
    clinical_status,
    clinical_status_code,
    verification_status,
    verification_status_code,
    category,
    category_display,
    severity,
    severity_display,
    condition_name,
    condition_code,
    condition_code_display,
    patient_reference,
    patient_display,
    encounter_reference,
    onset_datetime,
    onset_age,
    abatement_datetime,
    recorded_date,
    recorder_reference,
    asserter_reference,
    body_site_json,
    evidence_json,
    identifier_json,
    note_json,
    silver_version,
    source_version_id,
    source_last_updated,
    valid_from
FROM [FHIR_Lakehouse].[dbo].[silver_condition]
WHERE is_current = 1;

GO