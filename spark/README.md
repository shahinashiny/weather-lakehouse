# Spark package

`jobs/glue_transform_weather.py` is the deployed AWS Glue entry point. The helper functions at module scope are intentionally dependency-light so their parsing/unit logic can be covered by local pytest tests.
