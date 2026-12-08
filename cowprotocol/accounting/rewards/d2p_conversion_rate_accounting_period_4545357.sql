-- Query 4545357 refactored to use 5533118
-- No changes needed here when new chains are added to 5533118
-- An accounting period in progress gets the latest rate
-- Parameters:
--  {{start_time}} - start of the accounting period (inclusive)
--  {{end_time}}   - end of the accounting period (exclusive)
--  {{blockchain}} - network
--  {{price_date}} - optional; a day before end_time gives the rate of that day, empty gives the latest rate
-- price_end_time is the day whose price the rate uses

select
    timestamp '{{start_time}}' as start_time,
    timestamp '{{end_time}}' as end_time,
    cow_price / native_token_price as conversion_rate_cow_to_native,
    cast(end_time as timestamp) as price_end_time
from "query_5533118"
where
    blockchain = '{{blockchain}}'
    and end_time = date_trunc(
        'day',
        least(
            timestamp '{{end_time}}',
            coalesce(try(cast('{{price_date}}' as timestamp)), cast(now() as timestamp))
        )
    )
