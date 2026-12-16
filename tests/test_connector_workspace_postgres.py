"""Opt-in API + Alembic verification on disposable local PostgreSQL (port 55441)."""

import asyncio
import importlib.util
import os
import uuid
from collections.abc import AsyncIterator
from pathlib import Path

import asyncpg
import pytest
from alembic.operations import Operations
from alembic.runtime.migration import MigrationContext
from httpx import ASGITransport, AsyncClient
from sqlalchemy import text
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, create_async_engine

from app.infrastructure.database.base import Base
from app.infrastructure.database.session import get_db_session
from app.main import create_app
from app.modules.connectors.schemas import WorkspaceCreate
from app.modules.connectors.service import create_workspace

pytestmark = pytest.mark.skipif(
    os.getenv("CDP_CONNECTOR_APP_PG_TESTS") != "1", reason="opt-in local PostgreSQL integration"
)
MIGRATION_PATH = Path(__file__).resolve().parents[1] / "alembic/versions/005_workspace_app_id.py"


@pytest.fixture
async def db() -> AsyncIterator[tuple[object, AsyncSession]]:
    admin = await asyncpg.connect(
        host="127.0.0.1", port=55441, user="postgres", database="postgres"
    )
    name = "cdp_workspace_app_" + uuid.uuid4().hex
    assert not await admin.fetchval("SELECT 1 FROM pg_database WHERE datname=$1", name)
    await admin.execute(f'CREATE DATABASE "{name}" TEMPLATE template0 ENCODING \'UTF8\'')
    engine = create_async_engine(f"postgresql+asyncpg://postgres@127.0.0.1:55441/{name}")
    try:
        async with engine.begin() as connection:
            await connection.execute(text("CREATE SCHEMA platform"))
            await connection.execute(text("""
                CREATE TABLE platform.workspace (
                    workspace_id uuid PRIMARY KEY,
                    slug varchar(63) NOT NULL CONSTRAINT workspace_slug_key UNIQUE,
                    name varchar(255) NOT NULL, is_active boolean NOT NULL DEFAULT true,
                    created_at timestamptz NOT NULL DEFAULT now(),
                    updated_at timestamptz NOT NULL DEFAULT now()
                )
            """))
            spec = importlib.util.spec_from_file_location("workspace_app_migration", MIGRATION_PATH)
            assert spec and spec.loader
            revision = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(revision)

            def migrate(sync_connection: Connection) -> None:
                context = MigrationContext.configure(
                    sync_connection, opts={"target_metadata": Base.metadata}
                )
                with Operations.context(context):
                    revision.upgrade()

            await connection.run_sync(migrate)
        async with AsyncSession(engine, expire_on_commit=False) as session:
            yield engine, session
    finally:
        await engine.dispose()
        assert await admin.fetchval("SELECT 1 FROM pg_database WHERE datname=$1", name)
        await admin.execute(f'DROP DATABASE "{name}"')
        assert not await admin.fetchval("SELECT 1 FROM pg_database WHERE datname=$1", name)
        await admin.close()


async def test_workspace_migration_and_http_round_trip(db: tuple[object, AsyncSession]) -> None:
    _, session = db
    await _content_tables(session)
    app = create_app()
    app.dependency_overrides[get_db_session] = lambda: session
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        created = await client.post("/api/v1/workspaces", json={
            "slug": "app-42", "name": "App 42", "app_id": "00042"
        })
        assert created.status_code == 201
        key = created.json()["workspace_id"]
        assert created.json()["app_id"] == "00042"
        fetched = await client.get(f"/api/v1/workspaces/{key}")
        assert fetched.status_code == 200
        assert fetched.json()["app_id"] == "00042"
    stored = await session.scalar(
        text("SELECT app_id FROM platform.workspace WHERE workspace_id=:key"),
        {"key": uuid.UUID(key)},
    )
    assert stored == "00042"
    names = (await session.execute(text("""
        SELECT conname FROM pg_constraint WHERE conrelid='platform.workspace'::regclass
          AND contype='c'
    """))).scalars().all()
    assert names == ["ck_workspace_workspace_app_id_decimal"]


async def _content_tables(session: AsyncSession) -> None:
    await session.execute(text("CREATE SCHEMA connector"))
    for table in ("connection", "dataset"):
        await session.execute(text(f"CREATE TABLE connector.{table} (workspace_id uuid NOT NULL)"))
    await session.commit()


async def _add_workspace(
    session: AsyncSession,
    slug: str,
    app_id: str,
    *,
    age: int,
    datasets: int = 0,
    active: bool = True,
) -> str:
    key = uuid.uuid4()
    await session.execute(
        text("""INSERT INTO platform.workspace
                (workspace_id, slug, name, app_id, is_active, created_at)
                VALUES (:key, :slug, :slug, :app, :active, now() - make_interval(days => :age))"""),
        {"key": key, "slug": slug, "app": app_id, "active": active, "age": age},
    )
    for _ in range(datasets):
        await session.execute(
            text("INSERT INTO connector.dataset (workspace_id) VALUES (:key)"), {"key": key}
        )
    await session.commit()
    return str(key)


async def test_create_returns_the_workspace_the_app_already_has(
    db: tuple[object, AsyncSession],
) -> None:
    _, session = db
    await _content_tables(session)
    app = create_app()
    app.dependency_overrides[get_db_session] = lambda: session
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        async def create(slug: str, app_id: str) -> tuple[int, dict[str, str]]:
            response = await client.post(
                "/api/v1/workspaces", json={"slug": slug, "name": slug, "app_id": app_id}
            )
            return response.status_code, response.json()

        status, first = await create("buzzcdp-456", "456")
        assert status == 201
        for slug in ("buzzcdp-456", "buzzcdp-456-1a2b3c4d"):
            assert await create(slug, "456") == (201, first)
        # A slug taken by another app is still a conflict.
        assert await create("buzzcdp-456", "457") == (
            409, {"detail": "workspace slug already exists"}
        )
        assert await session.scalar(text("SELECT count(*) FROM platform.workspace")) == 1


async def test_create_picks_the_used_workspace_then_the_oldest(
    db: tuple[object, AsyncSession],
) -> None:
    _, session = db
    await _content_tables(session)
    await _add_workspace(session, "empty-oldest", "7", age=30)
    used = await _add_workspace(session, "used", "7", age=10, datasets=2)
    await _add_workspace(session, "used-less", "7", age=20, datasets=1)
    await _add_workspace(session, "switched-off", "7", age=40, datasets=9, active=False)
    oldest = await _add_workspace(session, "both-empty-old", "8", age=5)
    await _add_workspace(session, "both-empty-new", "8", age=1)
    await _add_workspace(session, "only-switched-off", "9", age=5, active=False)
    app = create_app()
    app.dependency_overrides[get_db_session] = lambda: session
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        got = {}
        for app_id in ("7", "8", "9"):
            response = await client.post(
                "/api/v1/workspaces",
                json={"slug": f"new-{app_id}", "name": "New", "app_id": app_id},
            )
            assert response.status_code == 201, response.text
            got[app_id] = response.json()
    assert got["7"]["workspace_id"] == used
    assert got["8"]["workspace_id"] == oldest
    assert got["9"]["slug"] == "new-9"


async def test_two_creates_at_once_make_one_workspace(db: tuple[AsyncEngine, AsyncSession]) -> None:
    engine, session = db
    await _content_tables(session)

    async def create(slug: str) -> uuid.UUID:
        async with AsyncSession(engine, expire_on_commit=False) as own:
            payload = WorkspaceCreate(slug=slug, name="Same app", app_id="77")
            return (await create_workspace(own, payload)).workspace_id

    keys = await asyncio.gather(*(create(f"same-{n}") for n in range(5)))
    assert len(set(keys)) == 1


async def test_workspace_migration_refuses_downgrade_while_connector_lineage_installed(
    db: tuple[AsyncEngine, AsyncSession],
) -> None:
    engine, session = db
    await session.rollback()
    async with engine.begin() as connection:
        await connection.execute(text("CREATE SCHEMA control"))
        await connection.execute(text("""
            CREATE FUNCTION control.connector_batch_app_scope(uuid)
            RETURNS TABLE(app_id text,error_code text) LANGUAGE sql AS $$
                SELECT NULL::text,NULL::text
            $$
        """))
        spec = importlib.util.spec_from_file_location("workspace_app_downgrade", MIGRATION_PATH)
        assert spec and spec.loader
        revision = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(revision)

        def downgrade(sync_connection: Connection) -> None:
            context = MigrationContext.configure(sync_connection)
            with Operations.context(context):
                revision.downgrade()

        with pytest.raises(RuntimeError, match="connector app lineage"):
            await connection.run_sync(downgrade)
        remains = await connection.scalar(text("""
            SELECT count(*) FROM pg_attribute
            WHERE attrelid='platform.workspace'::regclass AND attname='app_id' AND NOT attisdropped
        """))
        assert remains == 1
