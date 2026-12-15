# coding: utf-8
"""WorkflowCache 工作流 SQLite 持久缓存。

缓存内容分两类：
- ``agent_cache``：Agent 运行结果（MultiAgent 按单个 agent 分别缓存），
  以及未正常结束会话的 ACP sessionId（供下次按需 ACP load 续跑）；
- ``node_cache``：节点执行结果——终值（Result/None）、下游调度
  （Execute 链序列化为 [目标节点 id + 调用时参数]），或两者的组合；
  命中时重建重放。

联合键统一为 [会话作用域 + 工作流名 + 节点 ID + 载荷 hash]；节点载荷
包含函数源码体 hash（代码变更即失效）与全部有效参数。
任一成分无法 JSON 序列化时该条目不读也不写。
所有 sqlite 故障都降级为“无缓存”，绝不影响工作流运行。
"""

from __future__ import annotations

import hashlib
import json
import os
import pathlib
import sqlite3
import sys
import threading
import time
from dataclasses import dataclass
from typing import Any

DEFAULT_CACHE_DIRNAME = ".alkaid0"
# DEFAULT_CACHE_SUBDIR 缓存所在的专用子目录（<cwd>/.alkaid0/workflow/）。
# 缓存放进独立目录而不是直接放在 .alkaid0 下，是为了让 alkaid0 沙盒只放开
# 这一个目录：.alkaid0 的其余内容（会话库、记忆、已启用技能）仍然不可读写。
DEFAULT_CACHE_SUBDIR = "workflow"
DEFAULT_DB_FILENAME = "workflow.db"

_SCHEMA = """
CREATE TABLE IF NOT EXISTS agent_cache (
    key TEXT PRIMARY KEY,
    kind TEXT NOT NULL CHECK(kind IN ('result', 'session')),
    value TEXT NOT NULL,
    session_scope TEXT NOT NULL DEFAULT '',
    workflow TEXT NOT NULL,
    node_id TEXT NOT NULL,
    payload_hash TEXT NOT NULL,
    updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS node_cache (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    session_scope TEXT NOT NULL DEFAULT '',
    workflow TEXT NOT NULL,
    node_id TEXT NOT NULL,
    payload_hash TEXT NOT NULL,
    updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS agent_session_cache (
    key TEXT PRIMARY KEY,
    session_id TEXT NOT NULL,
    session_scope TEXT NOT NULL DEFAULT '',
    workflow TEXT NOT NULL,
    node_id TEXT NOT NULL,
    payload_hash TEXT NOT NULL,
    updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS send_cache (
    key TEXT PRIMARY KEY,
    kind TEXT NOT NULL CHECK(kind IN ('pending', 'result')),
    value TEXT NOT NULL,
    session_id TEXT NOT NULL DEFAULT '',
    session_scope TEXT NOT NULL DEFAULT '',
    workflow TEXT NOT NULL,
    node_id TEXT NOT NULL,
    payload_hash TEXT NOT NULL,
    updated_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_send_cache_pending
    ON send_cache (session_scope, workflow, node_id, kind);
"""


def default_db_path() -> pathlib.Path:
    """default_db_path() 当前工作目录下的默认缓存库路径 .alkaid0/workflow/workflow.db"""
    return (pathlib.Path.cwd() / DEFAULT_CACHE_DIRNAME
            / DEFAULT_CACHE_SUBDIR / DEFAULT_DB_FILENAME)


def _unwrap_cache_value(value: Any) -> Any:
    """_unwrap_cache_value() 把可缓存对象（如 AgentReply）还原为原始值"""
    if isinstance(value, dict):
        return {key: _unwrap_cache_value(item)
                for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_unwrap_cache_value(item) for item in value]
    unwrap = getattr(value, "_dynworkflow_cache_value", None)
    if callable(unwrap):
        return _unwrap_cache_value(unwrap())
    return value


def canonical_json(value: Any) -> str:
    """canonical_json() 确定性 JSON 序列化，作为哈希与存储的规范形式"""
    return json.dumps(_unwrap_cache_value(value), sort_keys=True,
                      ensure_ascii=False, separators=(",", ":"))


def try_hash(value: Any) -> str | None:
    """try_hash() 值可 JSON 序列化时返回 sha256，否则返回 None（不可序列化）"""
    try:
        payload = canonical_json(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _try_serialize(value: Any) -> str | None:
    """_try_serialize() 可序列化则返回规范 JSON 文本，否则 None"""
    try:
        return canonical_json(value)
    except (TypeError, ValueError, OverflowError):
        return None


def union_key(session_scope: str, workflow: str, node_id: str,
              payload_hash: str) -> str:
    """union_key() [会话作用域+工作流名+节点ID+载荷hash] 的联合键"""
    joined = "\x1f".join((session_scope, workflow, node_id, payload_hash))
    return hashlib.sha256(joined.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class CacheKey:
    """CacheKey 联合键及其组成成分（成分写入观测列，便于排查）"""

    key: str
    session_scope: str
    workflow: str
    node_id: str
    payload_hash: str


@dataclass(frozen=True)
class CacheContext:
    """CacheContext 单次节点执行对应的缓存上下文

    ``code_hash`` 为节点函数源码体的 sha256：函数体变更即产生新键，
    旧缓存自动失效。为 None（源码不可得）时不做节点缓存。
    """

    cache: WorkflowCache | None
    workflow: str
    node_id: str
    session_scope: str
    code_hash: str | None = None

    def agent_key(self, prompt: str, cwd: str) -> CacheKey | None:
        """agent_key() Agent 运行的联合键（prompt+workdir 拼合 hash）"""
        return self._make_key(try_hash({"prompt": prompt, "cwd": cwd}))

    def send_key(self, prompt: str) -> CacheKey | None:
        """send_key() 追加消息的联合键（payload hash 按 prompt hash）"""
        return self._make_key(try_hash(prompt))

    def node_key(self, args: dict[str, Any]) -> CacheKey | None:
        """node_key() 节点的联合键（代码体 hash + 函数所有参数拼合 hash）

        参数或代码体哈希不可用时返回 None（不缓存）。
        """
        if self.code_hash is None:
            return None
        return self._make_key(try_hash({"code": self.code_hash, "args": args}))

    def _make_key(self, payload_hash: str | None) -> CacheKey | None:
        if payload_hash is None or self.cache is None:
            return None
        return CacheKey(
            key=union_key(self.session_scope, self.workflow, self.node_id,
                          payload_hash),
            session_scope=self.session_scope,
            workflow=self.workflow,
            node_id=self.node_id,
            payload_hash=payload_hash,
        )


class WorkflowCache:
    """WorkflowCache 基于 SQLite 的容错缓存。

    任一操作失败都会把实例标记为 broken 并降级为“读未命中/写忽略”，
    保证缓存层故障不影响工作流本身。线程安全（内部互斥锁 + WAL）。
    """

    def __init__(self, db_path: str | os.PathLike[str]) -> None:
        self.db_path = pathlib.Path(db_path)
        self._lock = threading.Lock()
        self._broken = False
        self._conn: sqlite3.Connection | None = None
        try:
            self.db_path.parent.mkdir(parents=True, exist_ok=True)
            connection = sqlite3.connect(str(self.db_path),
                                         check_same_thread=False)
            connection.execute("PRAGMA journal_mode=WAL")
            connection.executescript(_SCHEMA)
            connection.commit()
            self._conn = connection
        except (OSError, sqlite3.Error) as exc:
            self._disable(exc)

    # === 内部工具 ===

    def _disable(self, exc: Exception) -> None:
        """_disable() 首次故障时提示一次并停用缓存"""
        already_broken = self._broken
        self._broken = True
        self._conn = None
        if not already_broken:
            print(f"[dynworkflow] workflow cache disabled: {exc}",
                  file=sys.stderr)

    def get_agent(self, info: CacheKey) -> tuple[str, str] | None:
        """get_agent() 查询 Agent 条目，返回 (kind, value)；未命中返回 None"""
        conn = self._conn
        if conn is None:
            return None
        try:
            with self._lock:
                row = conn.execute(
                    "SELECT kind, value FROM agent_cache WHERE key = ?",
                    (info.key,),
                ).fetchone()
        except sqlite3.Error as exc:
            self._disable(exc)
            return None
        if row is None:
            return None
        kind = str(row[0])
        if kind not in {"result", "session"}:
            return None
        try:
            parsed: Any = json.loads(str(row[1]))
        except json.JSONDecodeError:
            return None
        return kind, parsed

    def put_agent(self, info: CacheKey, kind: str, value: Any) -> bool:
        """put_agent() 写入 Agent 条目；value 不可序列化时忽略"""
        serialized = _try_serialize(value)
        if serialized is None or kind not in {"result", "session"}:
            return False
        return self._put("agent_cache", info, serialized, extra_kind=kind)

    # === Agent 成功会话的 session id（供结果命中后继续 send） ===

    def get_agent_session(self, info: CacheKey) -> str | None:
        """get_agent_session() 查询 Agent 成功结果的 session id"""
        conn = self._conn
        if conn is None:
            return None
        try:
            with self._lock:
                row = conn.execute(
                    "SELECT session_id FROM agent_session_cache WHERE key = ?",
                    (info.key,),
                ).fetchone()
        except sqlite3.Error as exc:
            self._disable(exc)
            return None
        if row is None:
            return None
        session_id = str(row[0])
        return session_id or None

    def put_agent_session(self, info: CacheKey, session_id: str) -> bool:
        """put_agent_session() 保存 Agent 成功结果的 session id"""
        if not session_id:
            return False
        return self._put_session("agent_session_cache", info, session_id)

    # === 追加消息（send）缓存：pending / result ===

    def get_send(self, info: CacheKey) -> tuple[str, Any, str] | None:
        """get_send() 查询 send 条目，返回 (kind, value, session_id)。

        kind 为 ``pending`` 时 value 为 None；kind 为 ``result`` 时 value 为结果。
        条目不存在或损坏时返回 None。
        """
        conn = self._conn
        if conn is None:
            return None
        try:
            with self._lock:
                row = conn.execute(
                    "SELECT kind, value, session_id FROM send_cache "
                    "WHERE key = ?",
                    (info.key,),
                ).fetchone()
        except sqlite3.Error as exc:
            self._disable(exc)
            return None
        if row is None:
            return None
        kind = str(row[0])
        if kind == "pending":
            return "pending", None, str(row[2])
        if kind != "result":
            return None
        try:
            parsed: Any = json.loads(str(row[1]))
        except json.JSONDecodeError:
            return None
        return "result", parsed, str(row[2])

    def put_send_pending(self, info: CacheKey, session_id: str) -> bool:
        """put_send_pending() 标记 send 已开始但尚未完成"""
        return self._put_send(info, "pending", "null", session_id)

    def put_send_result(self, info: CacheKey, value: Any,
                        session_id: str) -> bool:
        """put_send_result() 保存完成的 send 结果与更新后的 session id"""
        serialized = _try_serialize(value)
        if serialized is None:
            return False
        return self._put_send(info, "result", serialized, session_id)

    def _put_send(self, info: CacheKey, kind: str, serialized: str,
                  session_id: str) -> bool:
        conn = self._conn
        if conn is None:
            return False
        sql = (
            "INSERT OR REPLACE INTO send_cache "
            "(key, kind, value, session_id, session_scope, workflow, "
            "node_id, payload_hash, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)"
        )
        params: list[Any] = [
            info.key, kind, serialized, session_id, info.session_scope,
            info.workflow, info.node_id, info.payload_hash, time.time(),
        ]
        try:
            with self._lock:
                conn.execute(sql, params)
                conn.commit()
        except sqlite3.Error as exc:
            self._disable(exc)
            return False
        return True

    def has_pending_sends(self, session_scope: str, workflow: str,
                          node_id: str) -> bool:
        """has_pending_sends() 该节点是否仍存在未完成的 send 条目"""
        conn = self._conn
        if conn is None:
            return False
        try:
            with self._lock:
                row = conn.execute(
                    "SELECT 1 FROM send_cache WHERE session_scope = ? "
                    "AND workflow = ? AND node_id = ? AND kind = 'pending' "
                    "LIMIT 1",
                    (session_scope, workflow, node_id),
                ).fetchone()
        except sqlite3.Error as exc:
            self._disable(exc)
            return False
        return row is not None

    def _put_session(self, table: str, info: CacheKey,
                     session_id: str) -> bool:
        conn = self._conn
        if conn is None:
            return False
        sql = (
            f"INSERT OR REPLACE INTO {table} "
            "(key, session_id, session_scope, workflow, node_id, "
            "payload_hash, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)"
        )
        params: list[Any] = [
            info.key, session_id, info.session_scope, info.workflow,
            info.node_id, info.payload_hash, time.time(),
        ]
        try:
            with self._lock:
                conn.execute(sql, params)
                conn.commit()
        except sqlite3.Error as exc:
            self._disable(exc)
            return False
        return True

    @staticmethod
    def _valid_execute_items(items: Any) -> bool:
        """_valid_execute_items() 校验下游调度条目列表是否合法"""
        if not isinstance(items, list):
            return False
        for item in items:
            if (not isinstance(item, dict)
                    or not isinstance(item.get("node_id"), str)
                    or not isinstance(item.get("args"), dict)):
                return False
        return True

    def get_node(self, info: CacheKey) -> dict[str, Any] | None:
        """get_node() 查询节点条目。

        返回形如 ``{"kind": "none"}``、``{"kind": "result", "value": ...}``、
        ``{"kind": "executes", "items": [{"node_id": ..., "args": ...}]}``
        或 ``{"kind": "items", "items": [...]}``（Result 与下游调度组合）；
        格式非法视为未命中。
        """
        conn = self._conn
        if conn is None:
            return None
        try:
            with self._lock:
                row = conn.execute(
                    "SELECT value FROM node_cache WHERE key = ?",
                    (info.key,),
                ).fetchone()
        except sqlite3.Error as exc:
            self._disable(exc)
            return None
        if row is None:
            return None
        try:
            parsed: Any = json.loads(str(row[0]))
        except json.JSONDecodeError:
            return None
        if not isinstance(parsed, dict):
            return None
        kind = parsed.get("kind")
        if kind not in {"none", "result", "executes", "items"}:
            return None
        if kind == "executes":
            if not self._valid_execute_items(parsed.get("items")):
                return None
        elif kind == "items":
            items = parsed.get("items")
            if not isinstance(items, list) or not items:
                return None
            result_count = 0
            for item in items:
                if not isinstance(item, dict):
                    return None
                item_kind = item.get("kind")
                if item_kind == "result":
                    if "value" not in item:
                        return None
                    result_count += 1
                elif item_kind == "execute":
                    if (not isinstance(item.get("node_id"), str)
                            or not isinstance(item.get("args"), dict)):
                        return None
                else:
                    return None
            if result_count > 1:
                return None
        return parsed

    def put_node(self, info: CacheKey, descriptor: dict[str, Any]) -> bool:
        """put_node() 写入节点条目；描述符不可整体序列化时忽略"""
        payload = _try_serialize(descriptor)
        if payload is None:
            return False
        return self._put("node_cache", info, payload, extra_kind=None)

    def close(self) -> None:
        """close() 关闭底层连接（进程退出前非必须调用）"""
        conn = self._conn
        self._conn = None
        if conn is not None:
            try:
                with self._lock:
                    conn.close()
            except sqlite3.Error:
                pass

    def _put(self, table: str, info: CacheKey, serialized: str,
             *, extra_kind: str | None) -> bool:
        """_put() INSERT OR REPLACE 一条记录；kind 仅 agent_cache 使用"""
        conn = self._conn
        if conn is None:
            return False
        columns = ("key, value, session_scope, workflow, node_id,"
                   " payload_hash, updated_at")
        placeholders = "?, ?, ?, ?, ?, ?, ?"
        params: list[Any] = [
            info.key, serialized, info.session_scope, info.workflow,
            info.node_id, info.payload_hash, time.time(),
        ]
        if extra_kind is not None:
            columns += ", kind"
            placeholders += ", ?"
            params.append(extra_kind)
        sql = (f"INSERT OR REPLACE INTO {table} ({columns}) "
               f"VALUES ({placeholders})")
        try:
            with self._lock:
                conn.execute(sql, params)
                conn.commit()
        except sqlite3.Error as exc:
            self._disable(exc)
            return False
        return True
