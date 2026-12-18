-- Highest recorded daily maximum temperatures (quality-screened Gold only)
select station_id, observation_date, max_temp_c
from weather_lakehouse.gold_daily_weather
where max_temp_c is not null
order by max_temp_c desc
limit 10;

-- Monthly precipitation by country
select country_code, year, month,
       avg(total_rainfall_mm) as avg_station_rainfall_mm
from weather_lakehouse.gold_monthly_weather
where country_code is not null
group by country_code, year, month
order by avg_station_rainfall_mm desc;

-- Canada monthly temperature summaries
select year, month,
       avg(avg_daily_max_temp_c) as avg_station_daily_max_c,
       avg(avg_daily_min_temp_c) as avg_station_daily_min_c,
       avg(total_rainfall_mm) as avg_station_rainfall_mm
from weather_lakehouse.gold_monthly_weather
where country_code = 'CA'
group by year, month
order by year, month;

-- Stations with sparse data coverage in the selected period
select station_id, country_code, count(*) as observed_days
from weather_lakehouse.gold_daily_weather
where observation_date between date '2024-01-01' and date '2026-12-31'
group by station_id, country_code
order by observed_days asc
limit 100;


-- Latest pipeline runs and data-quality outcomes
select run_date, status, observation_files_count, rows_after_deduplication,
       accepted_rows, quarantined_rows, quarantine_rate
from weather_lakehouse.gold_pipeline_quality
order by created_at desc
limit 30;
