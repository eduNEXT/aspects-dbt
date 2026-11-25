-- One row per openedx-core competency criterion: one subsection (object_id)
-- assessed for one competency (tag_id), with its effective mastery rule as of the
-- last dump. A rule profile change re-dumps every criterion that uses it.
-- rule_op / rule_value / rule_label are parsed from rule_payload for the Grade rule
-- type, the only one openedx-core has today; other types get an empty op, a 0
-- value and their type as label.
-- ReplacingMergeTree(time_last_dumped) keeps the latest dump per key only after a
-- merge: read with FINAL.
{{
    config(
        materialized="materialized_view",
        schema=env_var("ASPECTS_EVENT_SINK_DATABASE", "event_sink"),
        engine=get_engine("ReplacingMergeTree(time_last_dumped)"),
        order_by="(id)",
        post_hook="OPTIMIZE TABLE {{ this }} {{ on_cluster() }} FINAL",
    )
}}
select
    id,
    uuid,
    group_id,
    tag_id,
    taxonomy_id,
    object_id,
    course_key,
    rule_source,
    rule_profile_id,
    rule_type,
    rule_payload,
    if(rule_type = 'Grade', JSONExtractString(rule_payload, 'op'), '') as rule_op,
    if(rule_type = 'Grade', JSONExtractFloat(rule_payload, 'value'), 0) as rule_value,
    multiIf(
        rule_op = 'gte',
        concat(toString(round(rule_value * 100, 1)), '% or higher'),
        rule_op = 'lte',
        concat(toString(round(rule_value * 100, 1)), '% or lower'),
        rule_op = 'eq',
        concat('exactly ', toString(round(rule_value * 100, 1)), '%'),
        rule_type
    ) as rule_label,
    archived,
    parseDateTime64BestEffort(time_last_dumped, 6) as time_last_dumped
from {{ source("event_sink", "competency_criterion") }}
