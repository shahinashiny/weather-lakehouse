-- Gold daily grain is one row per station and observation date.
select station_id, observation_date, count(*) as duplicate_count
from {{ ref('gold_daily_weather') }}
group by station_id, observation_date
having count(*) > 1
