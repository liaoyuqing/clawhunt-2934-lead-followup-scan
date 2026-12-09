"""Redis 分布式锁：SET NX PX 抢占，Lua 比较后释放，避免误删他人锁。"""

from __future__ import annotations

import uuid

import redis

RELEASE_SCRIPT = """
if redis.call('get', KEYS[1]) == ARGV[1] then
    return redis.call('del', KEYS[1])
end
return 0
"""


class LockHandle:
    def __init__(self, client: redis.Redis, key: str, token: str, ttl_ms: int) -> None:
        self._client = client
        self.key = key
        self.token = token
        self.ttl_ms = ttl_ms
        self._released = False

    def release(self) -> bool:
        """只有持有者才能删；返回是否真的删掉了。"""
        if self._released:
            return False
        deleted = self._client.eval(RELEASE_SCRIPT, 1, self.key, self.token)
        self._released = True
        return bool(deleted)

    def __enter__(self) -> LockHandle:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.release()


def make_client(redis_url: str) -> redis.Redis:
    """锁客户端：连接超时放宽，避免抖动把整轮扫描误判成失败。"""
    return redis.Redis.from_url(
        redis_url,
        decode_responses=True,
        socket_timeout=10,
        socket_connect_timeout=15,
        retry_on_timeout=True,
    )


def acquire(client: redis.Redis, key: str, ttl_ms: int) -> LockHandle | None:
    """抢锁；返回 None 表示锁已被别人持有。"""
    token = f"{uuid.uuid4().hex}"
    acquired = client.set(key, token, nx=True, px=ttl_ms)
    if not acquired:
        return None
    return LockHandle(client, key, token, ttl_ms)


def holder_token(client: redis.Redis, key: str) -> str | None:
    """仅供诊断：读锁键当前的值（不参与判定）。"""
    value = client.get(key)
    return value if isinstance(value, str) else None
