-- One row per learner x course run with the latest dumped state of the learner's
-- enrollment, from the event sink rather than from xAPI events: a learner who
-- enrolled before xAPI collection started has no `registered` event, so
-- dim_most_recent_enrollment leaves them out.
-- actor_id is the learner's xAPI actor id. Learners without one yet are left out,
-- since no status or xAPI event can reference them.
-- A view, because the nightly dump appends a full copy of course_enrollment and
-- the external id can be dumped after the enrollment: both are resolved on read.
{{
    config(
        materialized="view",
        schema=env_var("ASPECTS_EVENT_SINK_DATABASE", "event_sink"),
    )
}}
with
    latest_enrollments as (
        select
            course_key,
            user_id,
            argMax(is_active, time_last_dumped) as is_active,
            argMax(mode, time_last_dumped) as mode,
            argMax(created, time_last_dumped) as created,
            max(time_last_dumped) as last_dumped
        from {{ source("event_sink", "course_enrollment") }}
        group by course_key, user_id
    ),
    actors as (
        select user_id, argMax(external_user_id, time_last_dumped) as xapi_user_id
        from {{ source("event_sink", "external_id") }}
        where external_id_type = 'xapi'
        group by user_id
    )
select
    coalesce(
        get_org_from_course_url(enrollments.course_key),
        get_org_from_ccx_course_url(enrollments.course_key),
        ''
    ) as org,
    enrollments.course_key as course_key,
    enrollments.user_id as user_id,
    toString(actors.xapi_user_id) as actor_id,
    enrollments.is_active as is_active,
    enrollments.mode as mode,
    parseDateTime64BestEffort(enrollments.created, 6) as created,
    parseDateTime64BestEffort(enrollments.last_dumped, 6) as time_last_dumped
from latest_enrollments as enrollments
inner join actors on actors.user_id = enrollments.user_id
