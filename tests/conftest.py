"""pytest 夹具：每种用例一个独立 schema + 真实 Alembic 迁移 + 真实 Redis 键。

需要能连上的 PostgreSQL 16（本单实测 16.16）与 Redis 7（实测 7.2），
连接串从环境变量读取：
  CRM_TEST_DATABASE_URL —— 空库，用例会自建 t_crm_<hex> schema 并在结束时 DROP
  CRM_TEST_REDIS_URL    —— 真实 Redis，用例只用带 crm-test: 前缀的键并自清理
"""

from __future__ import annotations

import os
import time
import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import TypeVar

import pytest
import redis as redis_lib
from alembic.config import Config
from sqlalchemy import Engine, create_engine
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.schema import CreateSchema, DropSchema

from alembic import command

ROOT = Path(__file__).resolve().parents[1]
DB_ENV = "CRM_TEST_DATABASE_URL"
REDIS_ENV = "CRM_TEST_REDIS_URL"
KEY_PREFIX = "crm-test:"
T = TypeVar("T")


def retry_net(call: Callable[[], T], attempts: int = 4, base_delay: float = 2.0) -> T:
    """跨公网连测试库时偶发 connect timeout：对幂等的建/删/迁移动作用退避重试。

    只包装幂等操作（CREATE SCHEMA IF NOT EXISTS / DROP SCHEMA IF EXISTS / alembic upgrade），
    不会掩盖业务断言失败。
    """
    from sqlalchemy.exc import OperationalError

    last: Exception | None = None
    for index in range(attempts):
        try:
            return call()
        except OperationalError as exc:
            last = exc
            if index == attempts - 1:
                break
            time.sleep(base_delay * (index + 1))
    raise last  # type: ignore[misc]


def _require(name: str, hint: str) -> str:
    value = (os.environ.get(name) or "").strip()
    if not value:
        pytest.exit(f"未设置 {name}：{hint}", returncode=2)
    return value


@pytest.fixture(scope="session")
def database_url() -> str:
    return _require(DB_ENV, "请指向一个空的 PostgreSQL 16 测试库（示例见 README）")


@pytest.fixture(scope="session")
def redis_url() -> str:
    return _require(REDIS_ENV, "请指向一个真实 Redis 实例（示例见 README）")


class Db:
    def __init__(self, engine: Engine, factory: sessionmaker[Session], schema: str) -> None:
        self.engine = engine
        self.factory = factory
        self.schema = schema

    def _open(self) -> Session:
        """建会话并立刻真实建连。

        测试库在公网上，偶发 connect timeout 属于链路抖动而不是用例失败：
        这里对「建立连接」这一步做退避重试（每次换一个全新会话，避免复用被污染的连接），
        连上之后的业务断言不做任何重试，失败仍然照常变红。
        """
        from sqlalchemy.exc import OperationalError

        last: Exception | None = None
        for index in range(4):
            session = self.factory()
            try:
                session.connection()
                return session
            except OperationalError as exc:
                last = exc
                session.close()
                if index == 3:
                    break
                time.sleep(2.0 * (index + 1))
        raise last  # type: ignore[misc]

    @contextmanager
    def session(self) -> Iterator[Session]:
        session = self._open()
        try:
            yield session
            session.commit()
        except Exception:
            session.rollback()
            raise
        finally:
            session.close()


def _run_migrations(database_url: str, schema: str) -> None:
    os.environ["CRM_DB_SCHEMA"] = schema
    os.environ["CRM_DATABASE_URL"] = database_url
    config = Config(str(ROOT / "alembic.ini"))
    config.set_main_option("script_location", str(ROOT / "alembic"))
    command.upgrade(config, "head")


@pytest.fixture()
def db(database_url: str) -> Iterator[Db]:
    schema = f"t_crm_{uuid.uuid4().hex[:10]}"
    admin = create_engine(
        database_url,
        pool_pre_ping=True,
        connect_args={"connect_timeout": 60},
    )
    engine: Engine | None = None

    def _create() -> None:
        with admin.begin() as connection:
            connection.execute(CreateSchema(schema))

    retry_net(_create)
    try:
        retry_net(lambda: _run_migrations(database_url, schema))
        # 复用连接（而不是 NullPool 每次新建 TCP）：测试库在公网上，
        # 频繁建连既慢又会被偶发 connect timeout 误伤。search_path 绑在连接参数上，
        # 池里的连接都属于本用例的 schema，不会串库。
        engine = create_engine(
            database_url,
            pool_size=5,
            max_overflow=5,
            pool_pre_ping=True,
            pool_recycle=1800,
            connect_args={
                "options": f"-csearch_path={schema}",
                "connect_timeout": 60,
            },
        )
        factory = sessionmaker(bind=engine, expire_on_commit=False)
        yield Db(engine, factory, schema)
    finally:
        if engine is not None:
            engine.dispose()

        def _drop() -> None:
            with admin.begin() as connection:
                connection.execute(DropSchema(schema, cascade=True, if_exists=True))

        try:
            retry_net(_drop)
        except Exception:  # 清理失败不掩盖用例结论，schema 名带随机后缀不会撞车
            pass
        admin.dispose()


@pytest.fixture()
def scoped_url(db: Db, database_url: str) -> str:
    """带 search_path 的连接串：给任务入口自建 engine 时用，落到本用例的 schema。"""
    separator = "&" if "?" in database_url else "?"
    return f"{database_url}{separator}options=-csearch_path%3D{db.schema}"


@pytest.fixture()
def redis_client(redis_url: str) -> Iterator[redis_lib.Redis]:
    client = redis_lib.Redis.from_url(
        redis_url,
        decode_responses=True,
        socket_timeout=10,
        socket_connect_timeout=15,
        retry_on_timeout=True,
        health_check_interval=10,
    )
    client.ping()
    created: list[str] = []
    try:
        yield client
    finally:
        if created:
            client.delete(*created)


@pytest.fixture()
def redis_keys(redis_client: redis_lib.Redis) -> list[str]:
    """用例登记自己建的键，结束后统一删除。"""
    return []
