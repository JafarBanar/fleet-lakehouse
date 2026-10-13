"""Where the lakehouse lives: table names, landing folder and checkpoints.

The same pipeline code runs locally (Delta tables in a folder) and on Databricks (Unity Catalog
tables in `workspace.fleet`, files in volumes). Only this object differs between the two.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Lakehouse:
    namespace: str      # "fleet" locally, "workspace.fleet" on Databricks
    landing: str        # folder the simulator writes JSON-lines files into
    checkpoints: str    # streaming checkpoints, one subfolder per stream
    autoloader: bool = False  # Databricks Auto Loader (cloudFiles) instead of the plain file source
    max_files_per_trigger: int | None = None  # small micro-batches; set locally to exercise cross-batch logic

    def table(self, name: str) -> str:
        return f"{self.namespace}.{name}"

    @property
    def bronze(self) -> str:
        return self.table("bronze_telemetry")

    @property
    def silver(self) -> str:
        return self.table("silver_telemetry")

    @property
    def quarantine(self) -> str:
        return self.table("quarantine_telemetry")

    @property
    def alerts(self) -> str:
        return self.table("alerts")

    @property
    def vehicle_state(self) -> str:
        return self.table("vehicle_state")

    @property
    def kpi_5min(self) -> str:
        return self.table("gold_vehicle_kpi_5min")

    @property
    def alert_episodes(self) -> str:
        return self.table("gold_alert_episodes")

    def checkpoint(self, stream: str) -> str:
        return f"{self.checkpoints.rstrip('/')}/{stream}"


def local(root: str | Path = "data") -> Lakehouse:
    root = Path(root).resolve()
    return Lakehouse(namespace="fleet", landing=str(root / "landing" / "telemetry"),
                     checkpoints=str(root / "checkpoints"), max_files_per_trigger=1)


def databricks(catalog: str = "workspace", schema: str = "fleet") -> Lakehouse:
    return Lakehouse(namespace=f"{catalog}.{schema}",
                     landing=f"/Volumes/{catalog}/{schema}/landing/telemetry",
                     checkpoints=f"/Volumes/{catalog}/{schema}/checkpoints",
                     autoloader=True)
