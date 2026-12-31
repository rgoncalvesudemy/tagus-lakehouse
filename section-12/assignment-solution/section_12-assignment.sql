with latest as (

    select 
        origin.update_id as update_id
    from event_log(TABLE(tagus.silver.order_lines))
    where event_type = 'update_progress'
    order by timestamp DESC limit 1
),

rules as(
    SELECT e.name,
        sum(e.passed_records) AS passed,
        sum(e.failed_records) AS failed
    FROM event_log(TABLE(tagus.silver.order_lines))
    LATERAL VIEW explode(from_json(
        details:flow_progress:data_quality:expectations,
        'array<struct<name:string, dataset:string,
                    passed_records:int, failed_records:int>>')) AS e
    WHERE event_type = 'flow_progress' and origin.update_id = (Select update_id from latest)
    GROUP BY e.name)

    Select round(100 * sum(failed) FILTER (WHERE name in ('positive_quantity', 'known_product')) / max(passed + failed) FILTER (WHERE name = 'has_order_id'), 2) as dropped_pct
    from rules


