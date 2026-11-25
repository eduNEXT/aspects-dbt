-- One row per learner x subsection that has a subsection grade, from the xAPI
-- "earned" statements event-routing-backends makes of
-- edx.grades.subsection.grade_calculated. The LMS emits one each time it writes
-- the learner's persistent subsection grade (submission, rescore, override,
-- course-wide regrade), so:
-- - best_grade is the highest grade the learner ever had on the subsection
-- - latest_grade is the current one
-- - grade_writes counts those writes, not the learner's attempts
-- scaled is weighted earned / weighted possible over all the subsection's problems,
-- which is the graded fraction openedx-core applies mastery rules to whenever
-- every scored problem in the subsection is graded.
{{ config(materialized="view") }}

select
    org,
    course_key,
    actor_id,
    extract(object_id, '/xblock/([^/]+)') as subsection_block_id,
    count() as grade_writes,
    -- scaled_score is a Float32 (0.7 is stored as 0.69999...): widen and round so a
    -- grade equal to a mastery rule's threshold compares as meeting it.
    round(toFloat64(max(scaled_score)), 6) as best_grade,
    round(toFloat64(argMax(scaled_score, emission_time)), 6) as latest_grade,
    min(emission_time) as first_graded_at,
    max(emission_time) as last_graded_at
from {{ ref("grading_events") }} final
where
    verb_id = 'http://id.tincanapi.com/verb/earned'
    and position(object_id, '+type@sequential+') > 0
group by org, course_key, actor_id, subsection_block_id
