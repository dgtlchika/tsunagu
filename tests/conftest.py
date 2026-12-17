"""テスト用に queue_server をサブプロセスで起動するフィクスチャ。

サーバーは環境変数で設定する（本番と同じ作法）:
  QUEUE_DB    テスト用の一時SQLite
  QUEUE_TOKEN テスト用トークン
  QUEUE_PORT  空きポートを自動選択
"""
import json
import os
import socket
import subprocess
import sys
import time
import urllib.request

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TEST_TOKEN = "test-token-for-tsunagu"


def _free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class Client:
    def __init__(self, base, token):
        self.base = base
        self.token = token

    def call(self, method, path, body=None, token="__default__", raw_headers=None):
        headers = {"Content-Type": "application/json"}
        tok = self.token if token == "__default__" else token
        if tok:
            headers["Authorization"] = f"Bearer {tok}"
        if raw_headers:
            headers.update(raw_headers)
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(self.base + path, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                raw = resp.read()
                return resp.status, (json.loads(raw) if raw else None)
        except urllib.error.HTTPError as e:
            raw = e.read()
            try:
                return e.code, (json.loads(raw) if raw else None)
            except json.JSONDecodeError:
                return e.code, None


@pytest.fixture()
def client(tmp_path):
    port = _free_port()
    env = dict(os.environ)
    env.update({
        "QUEUE_BIND": "127.0.0.1",
        "QUEUE_PORT": str(port),
        "QUEUE_DB": str(tmp_path / "queue.db"),
        "QUEUE_TOKEN": TEST_TOKEN,
    })
    proc = subprocess.Popen(
        [sys.executable, os.path.join(ROOT, "queue_server.py")],
        env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
    )
    base = f"http://127.0.0.1:{port}"
    try:
        deadline = time.time() + 15
        while time.time() < deadline:
            if proc.poll() is not None:
                out = proc.stdout.read().decode() if proc.stdout else ""
                raise RuntimeError(f"server exited early: {out}")
            try:
                with urllib.request.urlopen(base + "/health", timeout=2) as resp:
                    if resp.status == 200:
                        break
            except Exception:
                time.sleep(0.1)
        else:
            raise RuntimeError("server did not become healthy in time")
        yield Client(base, TEST_TOKEN)
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
