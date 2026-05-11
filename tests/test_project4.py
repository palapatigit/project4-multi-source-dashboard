import json
import pytest
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, patch

from src.schema.canonical import CanonicalRecord
from src.connectors.api_connector import APIConnector
from src.connectors.file_connector import FileConnector
from src.connectors.db_connector import DBConnector
from src.storage.db import init_db, write_records, source_stats


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture()
def sample_record():
    return CanonicalRecord(
        source="test",
        ingested_at=datetime.now(timezone.utc),
        id="rec-1",
        title="Test Record",
        payload={"id": "rec-1", "title": "Test Record"},
        category="unit",
        tags=["a", "b"],
        raw={"id": "rec-1"},
    )


@pytest.fixture()
def tmp_db(tmp_path, monkeypatch):
    """Redirect storage layer to a temp SQLite file."""
    db_path = tmp_path / "test.db"
    monkeypatch.setattr("src.storage.db.DATABASE_URL", f"sqlite:///{db_path}")
    monkeypatch.setattr(
        "src.storage.db._engine",
        __import__("sqlalchemy").create_engine(
            f"sqlite:///{db_path}", connect_args={"check_same_thread": False}
        ),
    )
    init_db()
    yield db_path


# ---------------------------------------------------------------------------
# Schema
# ---------------------------------------------------------------------------

class TestCanonicalRecord:
    def test_required_fields(self, sample_record):
        assert sample_record.source == "test"
        assert sample_record.id == "rec-1"

    def test_defaults(self):
        r = CanonicalRecord(
            source="s",
            ingested_at=datetime.now(timezone.utc),
            id="1",
            title="T",
        )
        assert r.tags == []
        assert r.payload == {}
        assert r.raw == {}
        assert r.category is None

    def test_json_round_trip(self, sample_record):
        data = sample_record.model_dump_json()
        restored = CanonicalRecord.model_validate_json(data)
        assert restored.id == sample_record.id
        assert restored.tags == sample_record.tags


# ---------------------------------------------------------------------------
# Storage
# ---------------------------------------------------------------------------

class TestStorage:
    def test_write_and_stats(self, tmp_db, sample_record):
        count = write_records([sample_record])
        assert count == 1
        stats = source_stats()
        assert "test" in stats
        assert stats["test"]["count"] == 1

    def test_write_batch(self, tmp_db):
        records = [
            CanonicalRecord(
                source="batch",
                ingested_at=datetime.now(timezone.utc),
                id=str(i),
                title=f"Record {i}",
            )
            for i in range(10)
        ]
        count = write_records(records)
        assert count == 10
        assert source_stats()["batch"]["count"] == 10

    def test_empty_write(self, tmp_db):
        assert write_records([]) == 0


# ---------------------------------------------------------------------------
# APIConnector
# ---------------------------------------------------------------------------

class TestAPIConnector:
    def _make_connector(self):
        return APIConnector(
            name="test-api",
            base_url="https://example.com/api/items",
            field_map={"id": "item_id", "title": "name", "category": "type"},
        )

    @pytest.mark.asyncio
    async def test_fetch_maps_fields(self):
        raw = [{"item_id": "42", "name": "Widget", "type": "gadget"}]
        mock_response = MagicMock()
        mock_response.json.return_value = raw
        mock_response.raise_for_status = MagicMock()

        conn = self._make_connector()
        with patch("httpx.AsyncClient") as mock_client_cls:
            mock_client = MagicMock()
            mock_client.__aenter__ = AsyncMock(return_value=mock_client)
            mock_client.__aexit__ = AsyncMock(return_value=False)
            mock_client.get = MagicMock(return_value=mock_response)
            mock_client_cls.return_value = mock_client

            records = await conn.fetch()

        assert len(records) == 1
        assert records[0].id == "42"
        assert records[0].title == "Widget"
        assert records[0].category == "gadget"
        assert records[0].source == "test-api"

    @pytest.mark.asyncio
    async def test_health_check_success(self):
        conn = self._make_connector()
        mock_response = MagicMock(status_code=200)
        with patch("httpx.AsyncClient") as mock_client_cls:
            mock_client = AsyncMock()
            mock_client.__aenter__ = AsyncMock(return_value=mock_client)
            mock_client.__aexit__ = AsyncMock(return_value=False)
            mock_client.head = AsyncMock(return_value=mock_response)
            mock_client_cls.return_value = mock_client
            result = await conn.health_check()
        assert result is True

    @pytest.mark.asyncio
    async def test_health_check_failure(self):
        import httpx
        conn = self._make_connector()
        with patch("httpx.AsyncClient") as mock_client_cls:
            mock_client = AsyncMock()
            mock_client.__aenter__ = AsyncMock(return_value=mock_client)
            mock_client.__aexit__ = AsyncMock(return_value=False)
            mock_client.head = AsyncMock(side_effect=httpx.RequestError("timeout"))
            mock_client_cls.return_value = mock_client
            result = await conn.health_check()
        assert result is False


# ---------------------------------------------------------------------------
# FileConnector
# ---------------------------------------------------------------------------

class TestFileConnector:
    def test_fetch_csv(self, tmp_path):
        csv_file = tmp_path / "data.csv"
        csv_file.write_text("id,title,category\n1,Alpha,sports\n2,Beta,music\n")

        conn = FileConnector(name="files", watch_dir=str(tmp_path), archive_after=False)
        import asyncio
        records = asyncio.get_event_loop().run_until_complete(conn.fetch())

        assert len(records) == 2
        assert records[0].id == "1"
        assert records[1].title == "Beta"

    def test_fetch_json(self, tmp_path):
        json_file = tmp_path / "events.json"
        json_file.write_text(json.dumps([{"id": "x1", "title": "Event"}]))

        conn = FileConnector(name="files", watch_dir=str(tmp_path), archive_after=False)
        import asyncio
        records = asyncio.get_event_loop().run_until_complete(conn.fetch())

        assert len(records) == 1
        assert records[0].title == "Event"

    def test_archive_after(self, tmp_path):
        csv_file = tmp_path / "data.csv"
        csv_file.write_text("id,title\n1,Row\n")
        archive_dir = tmp_path / "archive"

        conn = FileConnector(
            name="files",
            watch_dir=str(tmp_path),
            archive_after=True,
            archive_dir=str(archive_dir),
        )
        import asyncio
        asyncio.get_event_loop().run_until_complete(conn.fetch())

        assert not csv_file.exists()
        assert (archive_dir / "data.csv").exists()

    @pytest.mark.asyncio
    async def test_health_check_missing_dir(self, tmp_path):
        conn = FileConnector(name="files", watch_dir=str(tmp_path / "nonexistent"))
        assert await conn.health_check() is False


# ---------------------------------------------------------------------------
# DBConnector
# ---------------------------------------------------------------------------

class TestDBConnector:
    def test_fetch_batched(self, tmp_path):
        from sqlalchemy import create_engine, text as sa_text

        db_path = tmp_path / "source.db"
        engine = create_engine(f"sqlite:///{db_path}")
        with engine.connect() as conn:
            conn.execute(sa_text("CREATE TABLE events (event_id TEXT, name TEXT, type TEXT, occurred_at TEXT)"))
            conn.execute(sa_text("INSERT INTO events VALUES ('e1','Alpha','click',NULL)"))
            conn.execute(sa_text("INSERT INTO events VALUES ('e2','Beta','view',NULL)"))
            conn.commit()

        connector = DBConnector(
            name="test-db",
            dsn=f"sqlite:///{db_path}",
            query="SELECT * FROM events",
            field_map={"id": "event_id", "title": "name", "category": "type", "timestamp": "occurred_at"},
            batch_size=1,
        )
        import asyncio
        records = asyncio.get_event_loop().run_until_complete(connector.fetch())

        assert len(records) == 2
        assert {r.id for r in records} == {"e1", "e2"}

    @pytest.mark.asyncio
    async def test_health_check_bad_dsn(self):
        connector = DBConnector(
            name="bad-db",
            dsn="sqlite:////nonexistent/path/db.sqlite",
            query="SELECT 1",
            field_map={},
        )
        result = await connector.health_check()
        assert result is False


# ---------------------------------------------------------------------------
# Scheduler flow
# ---------------------------------------------------------------------------

class TestIngestFlow:
    @pytest.mark.asyncio
    async def test_flow_writes_records(self, tmp_path, monkeypatch, tmp_db):
        from src.scheduler.flow import ingest_flow

        drop_dir = tmp_path / "drop"
        drop_dir.mkdir()
        (drop_dir / "data.csv").write_text("id,title\n1,FlowTest\n")

        monkeypatch.setenv("API_SOURCE_URL", "https://jsonplaceholder.typicode.com/posts")
        monkeypatch.setenv("FILE_DROP_DIR", str(drop_dir))
        monkeypatch.setenv("SOURCE_DB_DSN", f"sqlite:///{tmp_path}/source.db")

        api_records = [
            CanonicalRecord(
                source="rest-api",
                ingested_at=datetime.now(timezone.utc),
                id="1",
                title="API Post",
            )
        ]
        file_records = [
            CanonicalRecord(
                source="file-drop",
                ingested_at=datetime.now(timezone.utc),
                id="1",
                title="FlowTest",
            )
        ]

        with (
            patch("src.scheduler.flow.APIConnector") as MockAPI,
            patch("src.scheduler.flow.FileConnector") as MockFile,
            patch("src.scheduler.flow.DBConnector") as MockDB,
        ):
            MockAPI.return_value.health_check = AsyncMock(return_value=True)
            MockAPI.return_value.fetch = AsyncMock(return_value=api_records)
            MockFile.return_value.health_check = AsyncMock(return_value=True)
            MockFile.return_value.fetch = AsyncMock(return_value=file_records)
            MockDB.return_value.health_check = AsyncMock(return_value=False)
            MockDB.return_value.fetch = AsyncMock(return_value=[])

            await ingest_flow()

        stats = source_stats()
        assert stats["rest-api"]["count"] == 1
        assert stats["file-drop"]["count"] == 1

    @pytest.mark.asyncio
    async def test_flow_handles_connector_failure(self, tmp_path, monkeypatch, tmp_db):
        from src.scheduler.flow import ingest_flow

        monkeypatch.setenv("FILE_DROP_DIR", str(tmp_path / "drop"))
        monkeypatch.setenv("SOURCE_DB_DSN", f"sqlite:///{tmp_path}/source.db")

        with (
            patch("src.scheduler.flow.APIConnector") as MockAPI,
            patch("src.scheduler.flow.FileConnector") as MockFile,
            patch("src.scheduler.flow.DBConnector") as MockDB,
        ):
            MockAPI.return_value.health_check = AsyncMock(return_value=False)
            MockAPI.return_value.fetch = AsyncMock(return_value=[])
            MockFile.return_value.health_check = AsyncMock(return_value=False)
            MockFile.return_value.fetch = AsyncMock(return_value=[])
            MockDB.return_value.health_check = AsyncMock(return_value=False)
            MockDB.return_value.fetch = AsyncMock(return_value=[])

            # flow should complete without raising even when all connectors fail
            await ingest_flow()
