import asyncio
import os
from prefect import flow, get_run_logger, task
from prefect.tasks import task_input_hash
from datetime import timedelta
from src.connectors.api_connector import APIConnector
from src.connectors.file_connector import FileConnector
from src.connectors.db_connector import DBConnector
from src.storage.db import init_db, write_records


@task(retries=3, retry_delay_seconds=30, cache_key_fn=task_input_hash, cache_expiration=timedelta(minutes=5))
async def run_connector(connector, connector_name: str):
    logger = get_run_logger()
    healthy = await connector.health_check()
    if not healthy:
        raise RuntimeError(f"Health check failed for connector: {connector_name}")
    records = await connector.fetch()
    count = write_records(records)
    logger.info(f"{connector_name}: wrote {count} records")
    return count


@flow(name="multi-source-ingest", log_prints=True)
async def ingest_flow():
    init_db()

    api_conn = APIConnector(
        name="rest-api",
        base_url=os.environ.get("API_SOURCE_URL", "https://jsonplaceholder.typicode.com/posts"),
        field_map={"id": "id", "title": "title", "category": "userId"},
    )

    file_conn = FileConnector(
        name="file-drop",
        watch_dir=os.environ.get("FILE_DROP_DIR", "./data/drop"),
        archive_after=True,
    )

    db_conn = DBConnector(
        name="source-db",
        dsn=os.environ.get("SOURCE_DB_DSN", "sqlite:///./source.db"),
        query="SELECT * FROM events",
        field_map={"id": "event_id", "title": "name", "category": "type", "timestamp": "occurred_at"},
    )

    results = await asyncio.gather(
        run_connector(api_conn, "rest-api"),
        run_connector(file_conn, "file-drop"),
        run_connector(db_conn, "source-db"),
        return_exceptions=True,
    )

    for name, result in zip(["rest-api", "file-drop", "source-db"], results):
        if isinstance(result, Exception):
            print(f"[WARN] {name} failed: {result}")


if __name__ == "__main__":
    asyncio.run(ingest_flow())
