from abc import ABC, abstractmethod
from typing import List
from src.schema.canonical import CanonicalRecord


class BaseConnector(ABC):
    """Abstract base for all data source connectors."""

    def __init__(self, name: str):
        self.name = name

    @abstractmethod
    async def fetch(self) -> List[CanonicalRecord]:
        """Fetch records from the source and return as CanonicalRecord list."""

    @abstractmethod
    async def health_check(self) -> bool:
        """Return True if the source is reachable and healthy."""
