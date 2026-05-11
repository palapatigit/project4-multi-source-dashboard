import json
from typing import Dict, List
from sqlalchemy import (
    Column, DateTime, Integer, String, Text,
    create_engine, func, select,
)
from sqlalchemy.orm import DeclarativeBase, Session
from src.schema.canonical import CanonicalRecord

DATABASE_URL = "sqlite:///./dashboard.db"


class Base(DeclarativeBase):
    pass


class RecordORM(Base):
    __tablename__ = "records"

    pk = Column(Integer, primary_key=True, autoincrement=True)
    source = Column(String(128), nullable=False, index=True)
    ingested_at = Column(DateTime, nullable=False)
    id = Column(String(256), nullable=False)
    title = Column(String(512))
    category = Column(String(128), index=True)
    timestamp = Column(DateTime, nullable=True)
    tags = Column(Text)   # JSON array stored as text
    payload = Column(Text)
    raw = Column(Text)


_engine = create_engine(DATABASE_URL, connect_args={"check_same_thread": False})


def init_db() -> None:
    Base.metadata.create_all(_engine)


def write_records(records: List[CanonicalRecord]) -> int:
    """Persist a batch of canonical records; returns count written."""
    rows = [
        RecordORM(
            source=r.source,
            ingested_at=r.ingested_at,
            id=r.id,
            title=r.title,
            category=r.category,
            timestamp=r.timestamp,
            tags=json.dumps(r.tags),
            payload=json.dumps(r.payload),
            raw=json.dumps(r.raw),
        )
        for r in records
    ]
    with Session(_engine) as session:
        session.add_all(rows)
        session.commit()
    return len(rows)


def source_stats() -> Dict[str, Dict]:
    """Return per-source record counts and latest ingestion time."""
    with Session(_engine) as session:
        rows = session.execute(
            select(
                RecordORM.source,
                func.count(RecordORM.pk).label("count"),
                func.max(RecordORM.ingested_at).label("last_ingested"),
            ).group_by(RecordORM.source)
        ).all()
    return {
        row.source: {"count": row.count, "last_ingested": row.last_ingested}
        for row in rows
    }
