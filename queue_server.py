#!/usr/bin/env python3
"""Pull型キューサーバー（host-2）

重い推論ジョブをキューに積み、Mac側ワーカーが取りに来る（Pull型）ための
最小サービス。Python標準ライブラリのみで動作する。

環境変数:
  QUEUE_BIND  バインドアドレス（既定 127.0.0.1。private network参加後はそのIPを指定）
  QUEUE_PORT  ポート（既定 8790）
  QUEUE_DB    SQLiteファイルの場所（既定 /var/lib/tsunagu-queue/queue.db）
  QUEUE_TOKEN 認証トークン（必須。Authorization: Bearer <token>）
  CLAIM_TIMEOUT_SEC  claimed のまま放置されたジョブを queued に戻す秒数（既定 1800）

API:
  POST /jobs                {kind, payload} -> 201 {id}
  GET  /jobs/next?worker=X  最古の queued を原子的に claimed にして返す。無ければ 204
  POST /jobs/{id}/result    {status: "done"|"failed", result: ...} -> 200
  GET  /jobs/{id}           ジョブの状態を返す
  GET  /health              認証不要。{"ok": true}
"""
import json
import os
import sqlite3
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

BIND = os.environ.get("QUEUE_BIND", "127.0.0.1")
PORT = int(os.environ.get("QUEUE_PORT", "8790"))
DB_PATH = os.environ.get("QUEUE_DB", "/var/lib/tsunagu-queue/queue.db")
TOKEN = os.environ.get("QUEUE_TOKEN", "")
CLAIM_TIMEOUT = int(os.environ.get("CLAIM_TIMEOUT_SEC", "1800"))

WORKER_KINDS = {
    "worker-d": ("classify", "summary"),
    "worker-f": ("classify", "summary"),
    "worker-e": ("classify", "summary"),
    "worker-b": ("generate",),
    "worker-l": ("classify", "summary"),
    "worker-g": ("classify", "summary"),
}


def db():
    conn = sqlite3.connect(DB_PATH, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    return conn


def init_db():
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    with db() as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS jobs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                kind TEXT NOT NULL,
                payload TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'queued',
                result TEXT,
                worker TEXT,
                created_at REAL NOT NULL,
                claimed_at REAL,
                finished_at REAL
            )
            """
        )


def recycle_stale(conn):
    cutoff = time.time() - CLAIM_TIMEOUT
    conn.execute(
        "UPDATE jobs SET status='queued', worker=NULL, claimed_at=NULL "
        "WHERE status='claimed' AND claimed_at < ?",
        (cutoff,),
    )


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):  # アクセスログにトークンは残らない（ヘッダは出力されない）
        pass

    def _send(self, code, obj=None):
        body = b"" if obj is None else json.dumps(obj, ensure_ascii=False).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if body:
            self.wfile.write(body)

    def _auth_ok(self):
        return bool(TOKEN) and self.headers.get("Authorization") == f"Bearer {TOKEN}"

    def _body(self):
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length else b"{}"
        return json.loads(raw.decode("utf-8"))

    def do_GET(self):
        if self.path == "/health":
            return self._send(200, {"ok": True})
        if not self._auth_ok():
            return self._send(401, {"error": "unauthorized"})
        if self.path.startswith("/jobs/next"):
            worker = "unknown"
            if "worker=" in self.path:
                worker = self.path.split("worker=", 1)[1].split("&")[0]
            claimed = None
            with db() as conn:
                recycle_stale(conn)
                kinds = WORKER_KINDS.get(worker)
                if kinds:
                    ph = ",".join("?" * len(kinds))
                    row = conn.execute(
                        "UPDATE jobs SET status='claimed', worker=?, claimed_at=? "
                        f"WHERE id = (SELECT id FROM jobs WHERE status='queued' AND kind IN ({ph}) ORDER BY id LIMIT 1) "
                        "RETURNING id, kind, payload",
                        (worker, time.time(), *kinds),
                    ).fetchone()
                else:
                    row = conn.execute(
                        "UPDATE jobs SET status='claimed', worker=?, claimed_at=? "
                        "WHERE id = (SELECT id FROM jobs WHERE status='queued' ORDER BY id LIMIT 1) "
                        "RETURNING id, kind, payload",
                        (worker, time.time()),
                    ).fetchone()
                if row is not None:
                    claimed = {
                        "id": row["id"], "kind": row["kind"],
                        "payload": json.loads(row["payload"]),
                    }
            # コミット（with の終了）後にレスポンスを返す。二重クレーム防止のため
            if claimed is None:
                return self._send(204)
            return self._send(200, claimed)
        if self.path.startswith("/jobs/"):
            job_id = self.path.split("/")[2]
            with db() as conn:
                row = conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
                if row is None:
                    return self._send(404, {"error": "not found"})
                out = dict(row)
                out["payload"] = json.loads(out["payload"])
                if out["result"]:
                    try:
                        out["result"] = json.loads(out["result"])
                    except json.JSONDecodeError:
                        pass
                return self._send(200, out)
        return self._send(404, {"error": "not found"})

    def do_POST(self):
        if not self._auth_ok():
            return self._send(401, {"error": "unauthorized"})
        if self.path == "/jobs":
            data = self._body()
            kind = str(data.get("kind", "")).strip()
            if not kind:
                return self._send(400, {"error": "kind is required"})
            with db() as conn:
                cur = conn.execute(
                    "INSERT INTO jobs (kind, payload, created_at) VALUES (?, ?, ?)",
                    (kind, json.dumps(data.get("payload", {}), ensure_ascii=False), time.time()),
                )
                new_id = cur.lastrowid
            return self._send(201, {"id": new_id})
        if self.path.startswith("/jobs/") and self.path.endswith("/result"):
            job_id = self.path.split("/")[2]
            data = self._body()
            status = data.get("status")
            if status not in ("done", "failed"):
                return self._send(400, {"error": "status must be done or failed"})
            with db() as conn:
                cur = conn.execute(
                    "UPDATE jobs SET status=?, result=?, finished_at=? WHERE id=? AND status='claimed'",
                    (status, json.dumps(data.get("result"), ensure_ascii=False), time.time(), job_id),
                )
                updated = cur.rowcount
            if updated == 0:
                return self._send(409, {"error": "job not in claimed state"})
            return self._send(200, {"ok": True})
        return self._send(404, {"error": "not found"})


if __name__ == "__main__":
    if not TOKEN:
        raise SystemExit("QUEUE_TOKEN is required")
    init_db()
    ThreadingHTTPServer((BIND, PORT), Handler).serve_forever()
