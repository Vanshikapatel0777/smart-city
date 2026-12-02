from dataclasses import dataclass
from datetime import datetime, timezone


@dataclass(frozen=True)
class PipelineConfig:
    catalog: str = "workspace"
    raw_volume_path: str = "/Volumes/workspace/default/raw_files"
    ops_volume_path: str = "/Volumes/workspace/ops/checkpoints"
    bronze_schema: str = "bronze"
    silver_schema: str = "silver"
    gold_schema: str = "gold"
    ops_schema: str = "ops"
    run_id: str = ""

    def fqn(self, layer: str, table: str) -> str:
        # Resolve three-level Unity Catalog name consistently across notebooks
        schema_map = {
            "bronze": self.bronze_schema,
            "silver": self.silver_schema,
            "gold": self.gold_schema,
            "ops": self.ops_schema,
        }
        return f"{self.catalog}.{schema_map[layer]}.{table}"

    @classmethod
    def from_widgets(cls, dbutils=None) -> "PipelineConfig":
        # Default run ID works in interactive notebooks when no job context exists
        default_run = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        if dbutils is None:
            return cls(run_id=default_run)

        defaults = {
            "catalog": cls.catalog,
            "raw_volume_path": cls.raw_volume_path,
            "ops_volume_path": cls.ops_volume_path,
        }
        for name, default in defaults.items():
            dbutils.widgets.text(name, default)

        return cls(
            catalog=dbutils.widgets.get("catalog").strip(),
            raw_volume_path=dbutils.widgets.get("raw_volume_path").strip().rstrip("/"),
            ops_volume_path=dbutils.widgets.get("ops_volume_path").strip().rstrip("/"),
            run_id=default_run,
        )
