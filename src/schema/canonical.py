from datetime import datetime
from typing import Any, Dict, List, Optional
from pydantic import BaseModel, Field, field_serializer, ConfigDict


class CanonicalRecord(BaseModel):
    """Unified schema for all ingested records regardless of source."""

    model_config = ConfigDict()

    source: str = Field(..., description="Connector name that produced this record")
    ingested_at: datetime = Field(..., description="UTC timestamp of ingestion")
    id: str = Field(..., description="Source-scoped unique identifier")
    title: str = Field(..., description="Human-readable label for the record")
    payload: Dict[str, Any] = Field(default_factory=dict, description="Mapped fields after schema normalisation")
    category: Optional[str] = Field(None, description="Optional business category or type")
    timestamp: Optional[datetime] = Field(None, description="Source-side event timestamp if available")
    tags: List[str] = Field(default_factory=list, description="Free-form labels")
    raw: Dict[str, Any] = Field(default_factory=dict, description="Unmodified source payload for audit")

    @field_serializer("ingested_at", "timestamp")
    def serialize_dt(self, v: Optional[datetime]) -> Optional[str]:
        return v.isoformat() if v else None
