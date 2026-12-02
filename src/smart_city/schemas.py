from dataclasses import dataclass


@dataclass(frozen=True)
class DatasetSpec:
    name: str
    file_glob: str
    pk: str
    date_col: str
    trim_cols: tuple[str, ...]
    schema_hints: str
    cluster_cols: tuple[str, ...]
    dq_rules: dict[str, str]


DATASET_SPECS: dict[str, DatasetSpec] = {
    "traffic": DatasetSpec(
        name="traffic",
        file_glob="traffic*.csv",
        pk="traffic_id",
        date_col="record_date",
        trim_cols=("location_name",),
        # Keep raw date as STRING in Bronze so mixed date formats parse safely in Silver
        schema_hints=(
            "traffic_id STRING, location_id STRING, location_name STRING, "
            "record_date STRING, hour INT, vehicle_count INT, avg_speed_kmph DOUBLE"
        ),
        cluster_cols=("location_id", "record_date"),
        # Each SQL predicate describes a failure condition so every violated rule gets logged
        dq_rules={
            "corrupt_rescued_data": "_rescued_data IS NOT NULL",
            "missing_pk": "traffic_id IS NULL",
            "missing_location": "location_id IS NULL OR location_name IS NULL",
            "invalid_record_date": "record_date IS NULL",
            "invalid_hour": "hour IS NULL OR hour < 0 OR hour > 23",
            "invalid_vehicle_count": "vehicle_count IS NULL OR vehicle_count < 0",
            "invalid_speed": "avg_speed_kmph IS NULL OR avg_speed_kmph < 0",
        },
    ),
    "accident": DatasetSpec(
        name="accident",
        file_glob="accident*.csv",
        pk="accident_id",
        date_col="accident_date",
        trim_cols=("location_name", "severity"),
        schema_hints=(
            "accident_id STRING, location_id STRING, location_name STRING, "
            "accident_date STRING, hour INT, severity STRING, casualties INT"
        ),
        cluster_cols=("location_id", "accident_date"),
        dq_rules={
            "corrupt_rescued_data": "_rescued_data IS NOT NULL",
            "missing_pk": "accident_id IS NULL",
            "missing_location": "location_id IS NULL OR location_name IS NULL",
            "invalid_accident_date": "accident_date IS NULL",
            "invalid_hour": "hour IS NULL OR hour < 0 OR hour > 23",
            "invalid_severity": "severity IS NULL OR severity NOT IN ('Low', 'Medium', 'High')",
            "invalid_casualties": "casualties IS NULL OR casualties < 0",
        },
    ),
    "weather": DatasetSpec(
        name="weather",
        file_glob="weather*.csv",
        pk="weather_id",
        date_col="weather_date",
        trim_cols=("location_name",),
        schema_hints=(
            "weather_id STRING, location_id STRING, location_name STRING, "
            "weather_date STRING, temperature_c DOUBLE, rainfall_mm DOUBLE"
        ),
        cluster_cols=("location_id", "weather_date"),
        dq_rules={
            "corrupt_rescued_data": "_rescued_data IS NOT NULL",
            "missing_pk": "weather_id IS NULL",
            "missing_location": "location_id IS NULL OR location_name IS NULL",
            "invalid_weather_date": "weather_date IS NULL",
            "invalid_temperature": "temperature_c IS NULL OR temperature_c < -50 OR temperature_c > 60",
            "invalid_rainfall": "rainfall_mm IS NULL OR rainfall_mm < 0",
        },
    ),
}
