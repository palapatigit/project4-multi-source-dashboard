import csv
import json
import shutil
from datetime import datetime, timezone
from pathlib import Path
from typing import List, Optional
from src.connectors.base import BaseConnector
from src.schema.canonical import CanonicalRecord


SUPPORTED = {".csv", ".json"}


class FileConnector(BaseConnector):
    """Watches a drop folder for CSV/JSON files and optionally archives them."""

    def __init__(
        self,
        name: str,
        watch_dir: str,
        archive_after: bool = True,
        archive_dir: Optional[str] = None,
    ):
        super().__init__(name)
        self.watch_dir = Path(watch_dir)
        self.archive_after = archive_after
        self.archive_dir = Path(archive_dir) if archive_dir else self.watch_dir / "archive"

    def _read_file(self, path: Path) -> List[dict]:
        if path.suffix == ".csv":
            with path.open(newline="", encoding="utf-8") as f:
                return list(csv.DictReader(f))
        elif path.suffix == ".json":
            with path.open(encoding="utf-8") as f:
                data = json.load(f)
                return data if isinstance(data, list) else [data]
        return []

    def _archive(self, path: Path) -> None:
        self.archive_dir.mkdir(parents=True, exist_ok=True)
        shutil.move(str(path), self.archive_dir / path.name)

    async def fetch(self) -> List[CanonicalRecord]:
        results = []
        for path in sorted(self.watch_dir.iterdir()):
            if path.suffix not in SUPPORTED:
                continue
            for raw in self._read_file(path):
                results.append(
                    CanonicalRecord(
                        source=self.name,
                        ingested_at=datetime.now(timezone.utc),
                        id=str(raw.get("id", path.stem)),
                        title=raw.get("title", path.name),
                        payload=raw,
                        category=raw.get("category"),
                        timestamp=raw.get("timestamp"),
                        tags=raw.get("tags", []),
                        raw=raw,
                    )
                )
            if self.archive_after:
                self._archive(path)
        return results

    async def health_check(self) -> bool:
        return self.watch_dir.exists() and self.watch_dir.is_dir()
