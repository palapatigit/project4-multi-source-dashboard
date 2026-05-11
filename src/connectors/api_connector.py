import httpx
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
from src.connectors.base import BaseConnector
from src.schema.canonical import CanonicalRecord


class APIConnector(BaseConnector):
    """REST API connector with configurable field mapping."""

    def __init__(
        self,
        name: str,
        base_url: str,
        field_map: Dict[str, str],
        headers: Optional[Dict[str, str]] = None,
        timeout: float = 10.0,
    ):
        super().__init__(name)
        self.base_url = base_url
        self.field_map = field_map  # maps canonical field -> source field
        self.headers = headers or {}
        self.timeout = timeout

    def _map(self, record: Dict[str, Any]) -> Dict[str, Any]:
        return {canon: record.get(src) for canon, src in self.field_map.items()}

    async def fetch(self) -> List[CanonicalRecord]:
        async with httpx.AsyncClient(headers=self.headers, timeout=self.timeout) as client:
            response = client.get(self.base_url)
            response.raise_for_status()
            raw_records = response.json()

        results = []
        for raw in raw_records:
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
        return results

    async def health_check(self) -> bool:
        try:
            async with httpx.AsyncClient(timeout=5.0) as client:
                r = await client.head(self.base_url)
                return r.status_code < 500
        except httpx.RequestError:
            return False
