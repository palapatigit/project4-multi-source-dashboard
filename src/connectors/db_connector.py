from datetime import datetime, timezone
from typing import Any, Dict, List
from sqlalchemy import create_engine, text
from src.connectors.base import BaseConnector
from src.schema.canonical import CanonicalRecord


class DBConnector(BaseConnector):
    """SQLAlchemy-based connector with batched row fetching."""

    def __init__(
        self,
        name: str,
        dsn: str,
        query: str,
        field_map: Dict[str, str],
        batch_size: int = 500,
    ):
        super().__init__(name)
        self.dsn = dsn
        self.query = query
        self.field_map = field_map  # canonical -> column name
        self.batch_size = batch_size
        self._engine = create_engine(dsn)

    def _map(self, row: Dict[str, Any]) -> Dict[str, Any]:
        return {canon: row.get(src) for canon, src in self.field_map.items()}

    async def fetch(self) -> List[CanonicalRecord]:
        results = []
        with self._engine.connect() as conn:
            offset = 0
            while True:
                paginated = f"{self.query} LIMIT {self.batch_size} OFFSET {offset}"
                rows = conn.execute(text(paginated)).mappings().all()
                if not rows:
                    break
                for row in rows:
                    raw = dict(row)
                    mapped = self._map(raw)
                    results.append(
                        CanonicalRecord(
                            source=self.name,
                            ingested_at=datetime.now(timezone.utc),
                            id=str(mapped.get("id", "")),
                            title=mapped.get("title", ""),
                            payload=mapped,
                            category=mapped.get("category"),
                            timestamp=mapped.get("timestamp"),
                            tags=mapped.get("tags", []),
                            raw=raw,
                        )
                    )
                offset += self.batch_size
        return results

    async def health_check(self) -> bool:
        try:
            with self._engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            return True
        except Exception:
            return False
