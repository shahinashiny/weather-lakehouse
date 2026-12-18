-- Fact table grain is one row per station, observation date and element.
select station_id, observation_date, element, count(*) as duplicate_count
from {{ ref('fact_weather_observations') }}
group by station_id, observation_date, element
having count(*) > 1
