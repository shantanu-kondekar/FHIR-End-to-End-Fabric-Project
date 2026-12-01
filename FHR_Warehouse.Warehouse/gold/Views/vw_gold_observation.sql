CREATE   VIEW gold.vw_gold_observation
AS
SELECT
    id AS observation_id,
    status AS observation_status,
    category,
    category_display,
    observation_name,
    observation_code,
    observation_code_display,
    patient_reference,
    patient_display,
    encounter_reference,
    effective_datetime,
    issued,
    value_quantity,
    value_unit,
    value_unit_code,
    value_string,
    value_integer,
    value_datetime,
    value_concept,
    data_absent_reason,
    interpretation,
    performer,
    body_site,
    observation_method,
    component_json,
    silver_version,
    source_version_id,
    source_last_updated,
    valid_from
FROM [FHIR_Lakehouse].[dbo].[silver_observation]
WHERE is_current = 1;

GO