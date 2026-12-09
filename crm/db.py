"""数据库引擎与会话工厂。"""

from __future__ import annotations

from sqlalchemy import Engine, create_engine
from sqlalchemy.orm import Session, sessionmaker

from crm.config import Settings


def make_engine(settings: Settings) -> Engine:
    """生产引擎：连接失效自动重建，连接超时可配置（默认 10 秒）。"""
    return create_engine(
        settings.database_url,
        pool_pre_ping=True,
        future=True,
        connect_args={"connect_timeout": 10},
    )


def make_session_factory(engine: Engine) -> sessionmaker[Session]:
    return sessionmaker(bind=engine, expire_on_commit=False, future=True)
