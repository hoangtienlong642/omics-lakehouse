-- One row per sample (expression and/or clinical). BR-01/02/03/05/10, DQ-01/05/09.
with expression_samples as (
    select distinct project_id, sample_barcode from {{ source('bronze', 'expression_long') }}
),
clinical_samples as (
    select distinct project_id, sample_barcode from {{ source('bronze', 'clinical_long') }}
),
samples as (
    select
        coalesce(e.sample_barcode, c.sample_barcode) as sample_id,
        coalesce(e.project_id, c.project_id)         as project_id,
        e.sample_barcode is not null                 as has_expression,
        c.sample_barcode is not null                 as has_clinical
    from expression_samples e
    full outer join clinical_samples c
      on c.sample_barcode = e.sample_barcode and c.project_id = e.project_id
),
parsed as (
    -- 16-char sample barcode TCGA-<TSS>-<participant>-<type><vial>; no plate/center in Xena data.
    select
        *,
        regexp_extract(sample_id, '^(TCGA-[A-Z0-9]{2}-[A-Z0-9]{4})-[0-9]{2}[A-Z]$', 1)  as participant_id,
        regexp_extract(sample_id, '^TCGA-([A-Z0-9]{2})-[A-Z0-9]{4}-[0-9]{2}[A-Z]$', 1)  as tss,
        regexp_extract(sample_id, '^TCGA-[A-Z0-9]{2}-[A-Z0-9]{4}-([0-9]{2})[A-Z]$', 1)  as sample_type_code,
        regexp_extract(sample_id, '^TCGA-[A-Z0-9]{2}-[A-Z0-9]{4}-[0-9]{2}([A-Z])$', 1)  as vial
    from samples
),
typed as (
    select
        *,
        cast(sample_type_code as integer) between 1 and 9   as is_tumor,    -- TCGA: 01-09 tumor (BR-01)
        cast(sample_type_code as integer) between 10 and 19 as is_normal,   -- 10-19 normal (BR-02)
        -- BR-03 priority among one participant's tumor samples: primary first, then the rarer types.
        case sample_type_code
            when '01' then 1 when '03' then 2 when '06' then 3 when '02' then 4 when '05' then 5 when '07' then 6
            when '11' then 1 when '10' then 2
            else 9
        end as type_priority
    from parsed
),
ranked as (
    select
        *,
        participant_id is not null and has_expression and (is_tumor or is_normal) as is_eligible
    from typed
),
numbered as (
    select
        *,
        case when is_eligible then row_number() over (
            partition by is_eligible, participant_id, is_tumor
            order by type_priority, vial, sample_id) end as rank_in_participant
    from ranked
)
select
    sample_id,
    participant_id,
    project_id,
    tss,
    sample_type_code,
    vial,
    is_tumor,
    is_normal,
    has_expression,
    has_clinical,
    case
        when participant_id is null              then 'unparseable_barcode'
        when not has_expression                  then 'no_expression'
        when not (is_tumor or is_normal)         then 'not_tumor_or_normal'
        when rank_in_participant > 1             then 'lower_priority_sample_of_participant'
    end as exclusion_reason,
    coalesce(rank_in_participant = 1, false) as is_representative
from numbered
