-- A station/day must not have a daily maximum lower than its daily minimum.
select station_id, observation_date, max_temp_c, min_temp_c
from {{ ref('gold_daily_weather') }}
where max_temp_c is not null
  and min_temp_c is not null
  and max_temp_c < min_temp_c
