# Amazon QuickSight setup

The dashboard reads only dbt Gold tables through the Athena workgroup `weather-lakehouse-dev` (or the name emitted by Terraform).

1. In QuickSight, enable Athena access for the AWS account and region used by this project.
2. Confirm the QuickSight service role can use the Athena workgroup and read the lake bucket's `athena-results/` and Iceberg warehouse prefixes.
3. Create a new Athena data source and select the project Athena workgroup.
4. Import these Gold tables into SPICE for a small/medium portfolio demo, or use direct query if freshness is more important: `gold_daily_weather`, `gold_monthly_weather`, `gold_pipeline_quality`, `dim_weather_station`, `dim_country`, `dim_date`.
5. Build pages for Overview, Temperature, Rainfall (average station-level monthly totals, not a spatially weighted country total), Snowfall, Coverage/Quality and Country Comparison.
6. Use a country filter with `CA` as the default selection. Avoid labeling a 2024–2026 view as a climate-change trend; call it a recent weather-pattern comparison.

QuickSight has separate account, user and SPICE pricing. Review current AWS pricing before enabling it. Power BI is an optional alternative using an Athena ODBC connection; do not connect dashboards directly to Raw or Quarantine.
