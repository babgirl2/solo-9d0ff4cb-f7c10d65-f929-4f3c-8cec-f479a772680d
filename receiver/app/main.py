"""审计接收端（本地演示用）。

接收两类通知回执并永久留账，任何已提交回执都不会被覆盖或删除：
- failure  失败发布通知：键为 (env, release_no)，描述一次部署失败；
- rollback 回滚通知：键为 (env, release_no)，携带 target_release_no 指向同环境的失败发布。

入账规则：
- 相同 (env, release_no) 且内容一致的重试：返回既有回执，不新增记录（幂等）；
- 相同 (env, release_no) 但内容不同（如回滚改指另一个失败发布）：409 冲突，原回执保留；
- 不同回滚发布号指向同一失败发布：各自独立入账、一条不丢，台账上对该失败发布显示「关联冲突」。

结案/状态不在写入时下结论，而是在 GET /api/cases 读取时依据已提交回执实时推导，
因此回滚先于失败入账（乱序）、进程重启、重试等情况下，列表始终与库内回执一致：
- 同环境失败回执与唯一回滚回执到齐 → 已回滚（结案）；
- 失败入账超过 ROLLBACK_TIMEOUT_SECONDS（默认 86400=24h）仍无有效回滚 → 超时；
- 两个及以上不同回滚指向同一失败发布 → 关联冲突；
- 回滚已到、所指失败尚未到 → 暂列「待关联回滚」，失败到账后自动归位。

故障注入（仅演示）：simulate=lose_response（入库后丢响应）/ slow（慢回执）。
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone

from fastapi import FastAPI, Query
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel

DB_PATH = os.environ.get("DB_PATH", "/data/receiver.db")
STATIC_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static")
# 失败入账后多久仍无有效回滚即超时（秒）。生产默认 24h，本地自测可调小。
ROLLBACK_TIMEOUT_SECONDS = float(os.environ.get("ROLLBACK_TIMEOUT_SECONDS", "86400"))
VALID_SIMULATE = {"lose_response", "slow"}
VALID_KINDS = {"failure", "rollback"}

# 失败发布的派生状态
CASE_PENDING = "PENDING_ROLLBACK"   # 待回滚：失败已入账，尚无有效回滚且未超时
CASE_ROLLED_BACK = "ROLLED_BACK"    # 已回滚：同环境两份回执到齐且回滚唯一（结案）
CASE_TIMEOUT = "TIMEOUT"            # 超时：失败入账满 24h 仍无有效回滚
CASE_CONFLICT = "CONFLICT"          # 关联冲突：多个不同回滚指向同一失败发布


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def parse_iso(value: str) -> datetime:
    dt = datetime.fromisoformat(value)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def content_hash(env: str, release_no: str, kind: str, target_release_no: str | None) -> str:
    canonical = json.dumps(
        {
            "env": env,
            "release_no": release_no,
            "kind": kind,
            "target_release_no": target_release_no,
        },
        ensure_ascii=False,
        sort_keys=True,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def connect() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, isolation_level=None, timeout=10)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=5000")
    return conn


def init_db() -> None:
    os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)
    conn = connect()
    try:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS receipts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                env TEXT NOT NULL,
                release_no TEXT NOT NULL,
                kind TEXT NOT NULL,
                target_release_no TEXT,
                content_hash TEXT NOT NULL,
                received_at TEXT NOT NULL,
                UNIQUE(env, release_no)
            )
            """
        )
        # 兼容旧版表结构（早期版本只有 env/release_no/result/content_hash）
        cols = {r["name"] for r in conn.execute("PRAGMA table_info(receipts)").fetchall()}
        if "kind" not in cols:
            conn.execute("ALTER TABLE receipts ADD COLUMN kind TEXT NOT NULL DEFAULT 'failure'")
        if "target_release_no" not in cols:
            conn.execute("ALTER TABLE receipts ADD COLUMN target_release_no TEXT")
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_receipts_env_kind ON receipts(env, kind)"
        )
    finally:
        conn.close()


def row_to_dict(row: sqlite3.Row) -> dict:
    return {k: row[k] for k in row.keys()}


def fetch_dict(conn: sqlite3.Connection, rid: int) -> dict:
    row = conn.execute("SELECT * FROM receipts WHERE id=?", (rid,)).fetchone()
    return row_to_dict(row)


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    yield


app = FastAPI(title="审计接收端", lifespan=lifespan)


class ReceiptIn(BaseModel):
    env: str
    release_no: str
    kind: str = "failure"          # failure | rollback
    target_release_no: str | None = None  # 仅 rollback 需要：被回滚的失败发布号
    simulate: str | None = None    # lose_response | slow（演示用故障注入）
    # 旧客户端仍可能传 result：仅作可读标签，不参与身份判定
    result: str | None = None


@app.get("/api/health")
def health():
    return {"ok": True}


def _validate(body: ReceiptIn) -> tuple[str, str, str, str | None] | JSONResponse:
    env = body.env.strip()
    release_no = body.release_no.strip()
    kind = body.kind.strip()
    target = body.target_release_no.strip() if body.target_release_no else None
    if not env or not release_no:
        return JSONResponse(status_code=400, content={"detail": "env / release_no 均不能为空"})
    if len(env) > 64 or len(release_no) > 64:
        return JSONResponse(status_code=400, content={"detail": "字段长度不能超过 64 字符"})
    if kind not in VALID_KINDS:
        return JSONResponse(status_code=400,
                            content={"detail": f"kind 仅支持：{sorted(VALID_KINDS)}"})
    if kind == "rollback":
        if not target:
            return JSONResponse(status_code=400,
                                content={"detail": "回滚通知必须填写 target_release_no（失败发布号）"})
        if len(target) > 64:
            return JSONResponse(status_code=400,
                                content={"detail": "target_release_no 长度不能超过 64 字符"})
    elif target is not None:
        return JSONResponse(status_code=400,
                            content={"detail": "失败通知不允许携带 target_release_no"})
    if body.simulate is not None and body.simulate not in VALID_SIMULATE:
        return JSONResponse(status_code=400,
                            content={"detail": f"simulate 仅支持：{sorted(VALID_SIMULATE)}"})
    return env, release_no, kind, target


@app.post("/api/receipts")
def create_receipt(body: ReceiptIn):
    validated = _validate(body)
    if isinstance(validated, JSONResponse):
        return validated
    env, release_no, kind, target = validated

    ch = content_hash(env, release_no, kind, target)
    conn = connect()
    try:
        # BEGIN IMMEDIATE 保证并发同键「先查后插」串行化：同键只落一行
        conn.execute("BEGIN IMMEDIATE")
        try:
            row = conn.execute(
                "SELECT * FROM receipts WHERE env=? AND release_no=?", (env, release_no)
            ).fetchone()
            if row is not None:
                conn.execute("COMMIT")
                if row["content_hash"] == ch:
                    # 同内容重试：幂等返回既有回执，绝不重复记账
                    out = row_to_dict(row)
                    out["deduplicated"] = True
                    return JSONResponse(status_code=200, content=out)
                # 同键更换内容（含回滚改指其他失败发布）：报冲突，原回执原样保留
                return JSONResponse(status_code=409, content={
                    "detail": "相同环境与发布号已存在不同内容（同键更换关联目标视为冲突）",
                    "existing": row_to_dict(row),
                })
            cur = conn.execute(
                """INSERT INTO receipts
                   (env, release_no, kind, target_release_no, content_hash, received_at)
                   VALUES (?,?,?,?,?,?)""",
                (env, release_no, kind, target, ch, now_iso()),
            )
            rid = cur.lastrowid
            conn.execute("COMMIT")
        except sqlite3.Error:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        receipt = fetch_dict(conn, rid)
        # —— 故障注入（仅演示）：记录已提交入库，但调用方拿不到回执 ——
        if body.simulate == "lose_response":
            return JSONResponse(status_code=500,
                                content={"detail": "模拟故障：记录已入库，响应丢失"})
        if body.simulate == "slow":
            time.sleep(6)  # 长于发送端 3s 超时，回执实际已生成
        return JSONResponse(status_code=201, content=receipt)
    except sqlite3.Error as exc:
        return JSONResponse(status_code=500, content={"detail": f"接收端写入失败：{exc}"})
    finally:
        conn.close()


@app.get("/api/receipts")
def list_or_get_receipts(
    env: str | None = None,
    release_no: str | None = None,
    kind: str | None = None,
):
    """回执原账：默认全量；可按 env / kind 过滤；env+release_no 同时给出时查单条。"""
    conn = connect()
    try:
        if release_no is not None or (env is not None and release_no is not None):
            if not env or not release_no:
                return JSONResponse(status_code=400,
                                    content={"detail": "env 与 release_no 须同时提供"})
            row = conn.execute(
                "SELECT * FROM receipts WHERE env=? AND release_no=?", (env, release_no)
            ).fetchone()
            if row is None:
                return JSONResponse(status_code=404, content={"detail": "无此记录"})
            return row_to_dict(row)

        sql, params = "SELECT * FROM receipts", []
        if env:
            sql += " WHERE env=?"
            params.append(env)
            if kind:
                sql += " AND kind=?"
                params.append(kind)
        elif kind:
            sql += " WHERE kind=?"
            params.append(kind)
        sql += " ORDER BY id ASC"
        rows = conn.execute(sql, params).fetchall()
        return {"items": [row_to_dict(r) for r in rows]}
    finally:
        conn.close()


def _build_cases(conn: sqlite3.Connection, env_filter: str | None) -> dict:
    """依据已提交回执实时推导每个失败发布的结案状态。纯读操作，不写任何状态。"""
    rows = conn.execute(
        "SELECT * FROM receipts"
        + (" WHERE env=?" if env_filter else "")
        + " ORDER BY id ASC",
        (env_filter,) if env_filter else (),
    ).fetchall()

    failures: dict[tuple[str, str], sqlite3.Row] = {}
    # (env, 失败发布号) -> 指向它的回滚回执列表（不同 release_no 的回滚各占一条）
    linked: dict[tuple[str, str], list[sqlite3.Row]] = {}
    orphans: list[dict] = []
    now = datetime.now(timezone.utc)

    for r in rows:
        if r["kind"] == "failure":
            failures[(r["env"], r["release_no"])] = r
    for r in rows:
        if r["kind"] != "rollback":
            continue
        key = (r["env"], r["target_release_no"])
        if key in failures:
            linked.setdefault(key, []).append(r)
        else:
            # 回滚先于失败入账（乱序）：先作为待关联回滚保留，失败到账后自动归位
            orphans.append(row_to_dict(r))

    items = []
    for key, f in failures.items():
        rbs = linked.get(key, [])
        # 同一回滚发布号的重试只入账一次，故列表内天然是不同回滚
        distinct_rbs = {r["release_no"]: r for r in rbs}
        rb_list = [row_to_dict(r) for r in distinct_rbs.values()]
        f_at = parse_iso(f["received_at"])
        age = (now - f_at).total_seconds()
        overdue = age >= ROLLBACK_TIMEOUT_SECONDS

        if len(distinct_rbs) >= 2:
            status = CASE_CONFLICT
            closed = False
        elif len(distinct_rbs) == 1:
            status = CASE_ROLLED_BACK
            closed = True
        elif overdue:
            status = CASE_TIMEOUT
            closed = False
        else:
            status = CASE_PENDING
            closed = False

        # 回滚到达时失败是否已超时（SLA 是否被突破）；冲突时同样如实标注
        sla_breached = False
        if rb_list:
            first_rb_at = min(parse_iso(r["received_at"]) for r in rb_list)
            sla_breached = (first_rb_at - f_at).total_seconds() >= ROLLBACK_TIMEOUT_SECONDS
        else:
            sla_breached = overdue

        items.append({
            "env": f["env"],
            "release_no": f["release_no"],
            "status": status,
            "closed": closed,
            "overdue": overdue,
            "sla_breached": sla_breached,
            "age_seconds": int(age),
            "timeout_seconds": int(ROLLBACK_TIMEOUT_SECONDS),
            "failure_receipt": row_to_dict(f),
            "rollback_receipts": rb_list,
            "rollback_count": len(rb_list),
        })

    items.sort(key=lambda c: (c["env"], c["release_no"]))
    orphans.sort(key=lambda r: (r["env"], r["release_no"]))
    return {"items": items, "orphan_rollbacks": orphans}


@app.get("/api/cases")
def get_cases(env: str | None = Query(default=None)):
    """按环境列出失败发布的待回滚/已回滚/超时/关联冲突状态及关联回执。"""
    conn = connect()
    try:
        return _build_cases(conn, env.strip() if env else None)
    finally:
        conn.close()


@app.get("/")
def index():
    return FileResponse(os.path.join(STATIC_DIR, "index.html"))
