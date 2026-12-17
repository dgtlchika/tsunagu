#!/usr/bin/env python3
"""Pullキュー v2 のテストスイート（標準ライブラリのみ）。

設計正本 queue_v2_design_20261203.md の Step 別にテストを対応させる。
全フラグ off の回帰テスト（v1 同一挙動）を通すことが全ステップの前提。

実行: python3 -m unittest test_queue_v2 -v
"""
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
SERVER = os.path.join(HERE, "queue_server_v2.py")
TOKEN = "test-token"
_port_counter = [18800]


def next_port():
    _port_counter[0] += 1
    return _port_counter[0]


class Server:
    def __init__(self, env_extra=None, claim_timeout="1800"):
        self.dir = tempfile.mkdtemp(prefix="qtest-")
        self.db_path = os.path.join(self.dir, "queue.db")
        self.sidecar_path = os.path.join(self.dir, "queue_sidecar.db")
        self.port = next_port()
        env = dict(os.environ)
        # Codex レビュー指摘: 親環境を引き継ぐと本番設定に左右されるため、
        # 全フラグを明示的に off/既定にしてから env_extra で上書きする
        env.update({
            "QUEUE_BIND": "127.0.0.1",
            "QUEUE_PORT": str(self.port),
            "QUEUE_DB": self.db_path,
            "QUEUE_TOKEN": TOKEN,
            "CLAIM_TIMEOUT_SEC": str(claim_timeout),
            "QUEUE_VALIDATION_LOG": os.path.join(self.dir, "validation_warnings.log"),
            "QUEUE_QUOTA_SNAPSHOT": os.path.join(self.dir, "quota_snapshot.json"),
            "QUEUE_VALIDATION": "off",
            "QUEUE_SCHEMA_V2": "0",
            "QUEUE_RETRY": "0",
            "QUEUE_PRIORITY": "0",
            "QUEUE_ROUTES": "0",
            "QUEUE_QUOTA": "0",
            "QUEUE_WRITE_GUARD": "0",
            "QUEUE_PROPOSAL_HOLD": "0",
            "QUEUE_PROPOSAL_GRACE_SEC": "0",
            "QUEUE_ROUTES_KINDS": "",
            "QUEUE_FENCING": "transition",
            "QUEUE_ADMIN_TOKEN": "",
            "QUEUE_IDEMPOTENCY": "off",
            "QUEUE_WORKERS": "",
            "QUEUE_KNOWLEDGE": "0",
            "QUEUE_LEARNING": "0",
            "QUEUE_WRITE_LANE": "off",
            "QUEUE_APPROVAL": "off",
            "QUEUE_HUMANEYES": "0",
            "QUEUE_HUMANEYES_DB": os.path.join(self.dir, "queue_sidecar.db"),
        })
        if env_extra:
            env.update(env_extra)
        self.proc = subprocess.Popen(
            [sys.executable, SERVER], env=env,
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        self.base = f"http://127.0.0.1:{self.port}"
        deadline = time.time() + 15
        while time.time() < deadline:
            try:
                code, _ = self.raw("GET", "/health", auth=False)
                if code == 200:
                    return
            except Exception:
                pass
            time.sleep(0.1)
        raise RuntimeError("server did not start")

    def stop(self):
        self.proc.terminate()
        try:
            self.proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self.proc.kill()

    def raw(self, method, path, body=None, auth=True, token=None):
        req = urllib.request.Request(self.base + path, method=method)
        if auth:
            req.add_header("Authorization", f"Bearer {token or TOKEN}")
        data = None
        if body is not None:
            data = json.dumps(body).encode()
            req.add_header("Content-Type", "application/json")
        try:
            with urllib.request.urlopen(req, data=data, timeout=10) as res:
                text = res.read().decode()
                return res.status, (json.loads(text) if text else None)
        except urllib.error.HTTPError as e:
            text = e.read().decode()
            try:
                return e.code, (json.loads(text) if text else None)
            except json.JSONDecodeError:
                return e.code, None

    # 便利メソッド
    def submit(self, kind, payload, **top):
        body = {"kind": kind, "payload": payload}
        body.update(top)
        return self.raw("POST", "/jobs", body)

    def claim(self, worker):
        return self.raw("GET", f"/jobs/next?worker={worker}")

    def result(self, job_id, status, result=None, **extra):
        body = {"status": status, "result": result}
        body.update(extra)
        return self.raw("POST", f"/jobs/{job_id}/result", body)

    def get_job(self, job_id):
        return self.raw("GET", f"/jobs/{job_id}")

    def sql(self, query, params=()):
        conn = sqlite3.connect(self.db_path)
        try:
            cur = conn.execute(query, params)
            conn.commit()
            return cur.fetchall()
        finally:
            conn.close()


class ServerTestCase(unittest.TestCase):
    env_extra = None
    claim_timeout = "1800"

    @classmethod
    def setUpClass(cls):
        cls.srv = Server(cls.env_extra, cls.claim_timeout)

    @classmethod
    def tearDownClass(cls):
        cls.srv.stop()

    def setUp(self):
        self.srv.sql("DELETE FROM jobs")
        self.srv.sql("DELETE FROM workers") if self.has_workers() else None
        # 第3ラウンド: requeue_log もテスト間で持ち越さない
        self.srv.sql("DELETE FROM requeue_log")
        # 第7ラウンド: 学習ループの台帳・起案もテスト間で持ち越さない
        self.srv.sql("DELETE FROM knowledge_claims")
        self.srv.sql("DELETE FROM improvement_proposals")
        # 第7ラウンド 項目4: 承認記録もテスト間で持ち越さない
        self.srv.sql("DELETE FROM approvals")

    def has_workers(self):
        rows = self.srv.sql("SELECT name FROM sqlite_master WHERE type='table' AND name='workers'")
        return len(rows) > 0


# ---------------- 回帰: v1 同一挙動（全フラグ off） ----------------

class TestV1Regression(ServerTestCase):
    env_extra = {}

    def test_health_no_auth(self):
        # ④ health は実状態を含む形式に変わった（旧 {"ok": true} 固定は廃止）
        code, body = self.srv.raw("GET", "/health", auth=False)
        self.assertEqual(code, 200)
        self.assertTrue(body["ok"])
        self.assertTrue(body["db"])
        self.assertIn("counts", body)
        self.assertIn("oldest_queued_age_sec", body)

    def test_unauthorized(self):
        req = urllib.request.Request(self.srv.base + "/jobs", method="POST")
        req.add_header("Authorization", "Bearer wrong")
        req.add_header("Content-Type", "application/json")
        try:
            urllib.request.urlopen(req, data=b"{}", timeout=10)
            self.fail("should be 401")
        except urllib.error.HTTPError as e:
            self.assertEqual(e.code, 401)

    def test_submit_claim_done_flow(self):
        code, body = self.srv.submit("generate", {"prompt": "hello"})
        self.assertEqual(code, 201)
        jid = body["id"]
        code, job = self.srv.claim("worker-b")
        self.assertEqual(code, 200)
        self.assertEqual(job["id"], jid)
        self.assertEqual(job["payload"], {"prompt": "hello"})
        code, _ = self.srv.result(jid, "done", {"out": 1})
        self.assertEqual(code, 200)
        code, job = self.srv.get_job(jid)
        self.assertEqual(job["status"], "done")
        self.assertEqual(job["result"], {"out": 1})

    def test_worker_kinds_restriction(self):
        self.srv.submit("generate", {"prompt": "x"})
        code, _ = self.srv.claim("worker-d")
        self.assertEqual(code, 204)  # pixel は generate を取れない
        code, job = self.srv.claim("worker-b")
        self.assertEqual(code, 200)

    def test_unregistered_worker_claims_anything_v1(self):
        # C3（2026-12-04）で変更: ROUTES 無効時でも未登録ワーカーは 403。
        # v1 の「未登録でも全 kind 取得可」は廃止された
        self.srv.submit("generate", {"prompt": "x"})
        code, job = self.srv.claim("some-new-worker")
        self.assertEqual(code, 403)

    def test_unknown_kind_accepted_v1(self):
        code, _ = self.srv.submit("whatever", {"a": 1})
        self.assertEqual(code, 201)

    def test_result_requires_claimed(self):
        code, body = self.srv.submit("generate", {"prompt": "x"})
        code, _ = self.srv.result(body["id"], "done", None)
        self.assertEqual(code, 409)

    def test_kind_required(self):
        code, _ = self.srv.raw("POST", "/jobs", {"payload": {}})
        self.assertEqual(code, 400)


class TestClaimTimeoutRecycle(ServerTestCase):
    env_extra = {}
    claim_timeout = "1"

    def test_stale_claim_recycled(self):
        code, body = self.srv.submit("generate", {"prompt": "x"})
        jid = body["id"]
        code, _ = self.srv.claim("worker-b")
        self.assertEqual(code, 200)
        self.srv.sql("UPDATE jobs SET claimed_at=? WHERE id=?", (time.time() - 10, jid))
        code, job = self.srv.claim("worker-b")
        self.assertEqual(code, 200)
        self.assertEqual(job["id"], jid)


# ---------------- Step 1〜2: スキーマ検証 ----------------

class TestValidationWarn(ServerTestCase):
    env_extra = {"QUEUE_VALIDATION": "warn"}

    def test_warn_accepts_but_logs(self):
        code, _ = self.srv.submit("generate", {"text": "no prompt here"})
        self.assertEqual(code, 201)  # warn では受理する
        log_path = os.path.join(self.srv.dir, "validation_warnings.log")
        deadline = time.time() + 5
        content = ""
        while time.time() < deadline:
            if os.path.exists(log_path):
                with open(log_path, encoding="utf-8") as f:
                    content = f.read()
                if "payload.prompt" in content:
                    break
            time.sleep(0.1)
        self.assertIn("payload.prompt (non-empty string) is required", content)

    def test_warn_valid_no_log(self):
        code, _ = self.srv.submit("generate", {"prompt": "ok"})
        self.assertEqual(code, 201)

    def test_warn_consult_no_log(self):
        # consult は正規 kind（2026-12-07 に validator へ登録）。
        # 未登録時代は warn ログに unknown kind として残り続けていた
        code, _ = self.srv.submit("consult", {"text": "ok"})
        self.assertEqual(code, 201)
        log_path = os.path.join(self.srv.dir, "validation_warnings.log")
        if os.path.exists(log_path):
            with open(log_path, encoding="utf-8") as f:
                self.assertNotIn("consult", f.read())


class TestValidationEnforce(ServerTestCase):
    env_extra = {"QUEUE_VALIDATION": "enforce"}

    def test_generate_missing_prompt_400(self):
        code, body = self.srv.submit("generate", {"text": "x"})
        self.assertEqual(code, 400)
        self.assertEqual(body["error"], "payload.prompt (non-empty string) is required")
        self.assertEqual(body["missing"], ["prompt"])

    def test_generate_empty_prompt_400(self):
        code, _ = self.srv.submit("generate", {"prompt": ""})
        self.assertEqual(code, 400)

    def test_classify_missing_labels_400(self):
        code, body = self.srv.submit("classify", {"text": "abc"})
        self.assertEqual(code, 400)
        self.assertIn("labels", body["missing"])

    def test_classify_bad_labels_400(self):
        code, _ = self.srv.submit("classify", {"text": "abc", "labels": []})
        self.assertEqual(code, 400)
        code, _ = self.srv.submit("classify", {"text": "abc", "labels": [1, 2]})
        self.assertEqual(code, 400)

    def test_summary_missing_text_400(self):
        code, _ = self.srv.submit("summary", {})
        self.assertEqual(code, 400)

    def test_payload_not_object_400(self):
        code, _ = self.srv.submit("generate", "just-a-string")
        self.assertEqual(code, 400)

    def test_unknown_kind_400(self):
        code, body = self.srv.submit("whatever", {})
        self.assertEqual(code, 400)
        self.assertIn("unknown kind", body["error"])

    def test_valid_payloads_201_and_extra_keys_ok(self):
        self.assertEqual(self.srv.submit("generate", {"prompt": "x", "extra": 1})[0], 201)
        self.assertEqual(self.srv.submit("classify", {"text": "x", "labels": ["a"]})[0], 201)
        self.assertEqual(self.srv.submit("summary", {"text": "x"})[0], 201)

    def test_consult_payloads(self):
        # consult（2026-12-07 追加）: text 必須。本番の consult ジョブ
        # 31件すべて {"text": ...} 形式であることを実測して契約化した
        self.assertEqual(self.srv.submit("consult", {"text": "x"})[0], 201)
        code, body = self.srv.submit("consult", {})
        self.assertEqual(code, 400)
        self.assertIn("text", body["missing"])
        code, _ = self.srv.submit("consult", {"text": ""})
        self.assertEqual(code, 400)

    def test_review_payloads(self):
        # review（2026-12-05 追加）: text 必須、focus/instruction は任意の文字列
        self.assertEqual(self.srv.submit("review", {"text": "x"})[0], 201)
        self.assertEqual(
            self.srv.submit("review", {"text": "x", "focus": "正確さ", "instruction": "見て"})[0],
            201)
        code, body = self.srv.submit("review", {})
        self.assertEqual(code, 400)
        self.assertIn("text", body["missing"])
        code, _ = self.srv.submit("review", {"text": "x", "focus": 123})
        self.assertEqual(code, 400)

    def test_top_level_validation(self):
        code, _ = self.srv.submit("generate", {"prompt": "x"}, priority=5)
        self.assertEqual(code, 400)
        code, _ = self.srv.submit("generate", {"prompt": "x"}, on_expire="boom")
        self.assertEqual(code, 400)
        code, _ = self.srv.submit("generate", {"prompt": "x"}, max_attempts=99)
        self.assertEqual(code, 400)
        code, _ = self.srv.submit("generate", {"prompt": "x"}, priority=1, max_attempts=5)
        self.assertEqual(code, 201)


# ---------------- Step 3: スキーマ移行 ----------------

class TestSchemaMigration(unittest.TestCase):
    def _make_v1_db(self, path):
        conn = sqlite3.connect(path)
        conn.execute(
            """CREATE TABLE jobs (
                id INTEGER PRIMARY KEY AUTOINCREMENT, kind TEXT NOT NULL, payload TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'queued', result TEXT, worker TEXT,
                created_at REAL NOT NULL, claimed_at REAL, finished_at REAL)"""
        )
        conn.execute(
            "INSERT INTO jobs (kind, payload, status, created_at) VALUES ('generate', '{\"prompt\": \"old\"}', 'done', 1.0)"
        )
        conn.commit()
        conn.close()

    def test_migration_adds_columns_and_preserves_data(self):
        d = tempfile.mkdtemp(prefix="qmig-")
        db_path = os.path.join(d, "queue.db")
        self._make_v1_db(db_path)
        env = dict(os.environ, QUEUE_BIND="127.0.0.1", QUEUE_PORT=str(next_port()),
                   QUEUE_DB=db_path, QUEUE_TOKEN=TOKEN, QUEUE_SCHEMA_V2="1")
        proc = subprocess.Popen([sys.executable, SERVER], env=env,
                                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            time.sleep(1.0)
            conn = sqlite3.connect(db_path)
            cols = {r[1] for r in conn.execute("PRAGMA table_info(jobs)")}
            for c in ("priority", "deadline_at", "on_expire", "attempts", "max_attempts",
                      "error_class", "last_error", "next_attempt_at"):
                self.assertIn(c, cols)
            tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            self.assertIn("workers", tables)
            row = conn.execute("SELECT status, priority, on_expire, attempts, max_attempts FROM jobs WHERE id=1").fetchone()
            self.assertEqual(row, ("done", 0, "escalate", 0, 3))
            conn.close()
        finally:
            proc.terminate()
            proc.wait(timeout=5)

    def test_migration_idempotent(self):
        d = tempfile.mkdtemp(prefix="qmig-")
        db_path = os.path.join(d, "queue.db")
        self._make_v1_db(db_path)
        for _ in range(2):
            env = dict(os.environ, QUEUE_BIND="127.0.0.1", QUEUE_PORT=str(next_port()),
                       QUEUE_DB=db_path, QUEUE_TOKEN=TOKEN, QUEUE_SCHEMA_V2="1")
            proc = subprocess.Popen([sys.executable, SERVER], env=env,
                                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            try:
                time.sleep(0.7)
                self.assertIsNone(proc.poll(), "server exited during startup (migration not idempotent?)")
            finally:
                proc.terminate()
                proc.wait(timeout=5)
        conn = sqlite3.connect(db_path)
        self.assertEqual(conn.execute("SELECT COUNT(*) FROM jobs").fetchone()[0], 1)
        conn.close()


# ---------------- Step 4: 失敗分類・リトライ・デッドレター ----------------

class TestRetry(ServerTestCase):
    env_extra = {"QUEUE_RETRY": "1", "QUEUE_VALIDATION": "enforce"}

    def _submit_and_claim(self, worker="worker-e", **top):
        code, body = self.srv.submit("classify", {"text": "t", "labels": ["a"]}, **top)
        self.assertEqual(code, 201)
        jid = body["id"]
        code, job = self.srv.claim(worker)
        self.assertEqual(code, 200)
        self.assertEqual(job["id"], jid)
        return jid

    def test_transient_failure_requeues_with_backoff(self):
        jid = self._submit_and_claim()
        before = time.time()
        code, _ = self.srv.result(jid, "failed", {"error": "[WinError 10061] connection refused"})
        self.assertEqual(code, 200)
        _, job = self.srv.get_job(jid)
        self.assertEqual(job["status"], "queued")
        self.assertEqual(job["error_class"], "transient")
        self.assertEqual(job["attempts"], 1)
        self.assertGreaterEqual(job["next_attempt_at"], before + 55)
        self.assertLessEqual(job["next_attempt_at"], before + 65)
        # バックオフ中は claim できない
        code, _ = self.srv.claim("worker-e")
        self.assertEqual(code, 204)
        # 時刻を過ぎたら claim できる
        self.srv.sql("UPDATE jobs SET next_attempt_at=? WHERE id=?", (time.time() - 1, jid))
        code, job2 = self.srv.claim("worker-e")
        self.assertEqual(code, 200)
        self.assertEqual(job2["id"], jid)

    def test_permanent_failure_goes_dead_immediately(self):
        jid = self._submit_and_claim()
        self.srv.result(jid, "failed", {"error": "payload.prompt (non-empty string) is required"})
        _, job = self.srv.get_job(jid)
        self.assertEqual(job["status"], "dead")
        self.assertEqual(job["error_class"], "permanent")
        self.assertEqual(job["attempts"], 1)

    def test_unknown_retries_once_then_dead(self):
        jid = self._submit_and_claim()
        self.srv.result(jid, "failed", {"error": "something weird happened"})
        _, job = self.srv.get_job(jid)
        self.assertEqual(job["status"], "queued")
        self.assertEqual(job["error_class"], "unknown")
        self.srv.sql("UPDATE jobs SET next_attempt_at=? WHERE id=?", (time.time() - 1, jid))
        self.srv.claim("worker-e")
        self.srv.result(jid, "failed", {"error": "something weird happened again"})
        _, job = self.srv.get_job(jid)
        self.assertEqual(job["status"], "dead")

    def test_transient_exhaustion_goes_dead(self):
        # B2（2026-12-04）: max_attempts は「最大実行回数」。max_attempts=1 は
        # 1回目の失敗で dead（旧仕様は attempts<=max_attempts で最大2回実行だった）
        jid = self._submit_and_claim(max_attempts=1)
        self.srv.result(jid, "failed", {"error": "connection timed out"})
        _, job = self.srv.get_job(jid)
        self.assertEqual(job["status"], "dead")
        self.assertEqual(job["attempts"], 1)

    def test_transient_max3_means_three_executions(self):
        # B2: 既定の考え方「最大3回」を max_attempts=3 で確認する
        jid = self._submit_and_claim(max_attempts=3)
        for i in (1, 2):
            self.srv.result(jid, "failed", {"error": "connection timed out"})
            _, job = self.srv.get_job(jid)
            self.assertEqual(job["status"], "queued")
            self.assertEqual(job["attempts"], i)
            self.srv.sql("UPDATE jobs SET next_attempt_at=? WHERE id=?", (time.time() - 1, jid))
            self.srv.claim("worker-e")
        self.srv.result(jid, "failed", {"error": "connection timed out"})
        _, job = self.srv.get_job(jid)
        self.assertEqual(job["status"], "dead")
        self.assertEqual(job["attempts"], 3)

    def test_worker_declared_error_class_wins(self):
        jid = self._submit_and_claim()
        # 文面は transient 風でも、ワーカー申告の permanent を優先する
        self.srv.result(jid, "failed", {"error": "connection exploded"}, error_class="permanent")
        _, job = self.srv.get_job(jid)
        self.assertEqual(job["status"], "dead")
        self.assertEqual(job["error_class"], "permanent")

    def test_done_unaffected(self):
        jid = self._submit_and_claim()
        self.srv.result(jid, "done", {"label": "a"})
        _, job = self.srv.get_job(jid)
        self.assertEqual(job["status"], "done")
        self.assertEqual(job["attempts"], 0)

    def test_requeue_dead_job(self):
        jid = self._submit_and_claim()
        self.srv.result(jid, "failed", {"error": "invalid request"})
        _, job = self.srv.get_job(jid)
        self.assertEqual(job["status"], "dead")
        # 第4ラウンド: dead からの復帰にも承認記録（actor＋reason）が必須
        code, _ = self.srv.raw("POST", f"/jobs/{jid}/requeue", {})
        self.assertEqual(code, 400)
        code, body = self.srv.raw("POST", f"/jobs/{jid}/requeue",
                                  {"actor": "op", "reason": "manual retry after fix"})
        self.assertEqual(code, 200)
        self.assertEqual(body["from_status"], "dead")
        _, job = self.srv.get_job(jid)
        self.assertEqual(job["status"], "queued")
        self.assertEqual(job["attempts"], 0)
        self.assertIsNone(job["error_class"])

    def test_requeue_non_dead_409(self):
        code, body = self.srv.submit("classify", {"text": "t", "labels": ["a"]})
        code, _ = self.srv.raw("POST", f"/jobs/{body['id']}/requeue",
                               {"actor": "op", "reason": "not dead yet"})
        self.assertEqual(code, 409)

    def test_list_dead(self):
        jid = self._submit_and_claim()
        self.srv.result(jid, "failed", {"error": "unsupported model"})
        code, body = self.srv.raw("GET", "/jobs?status=dead")
        self.assertEqual(code, 200)
        self.assertEqual([j["id"] for j in body["jobs"]], [jid])
        code, body = self.srv.raw("GET", "/jobs?status=done")
        self.assertEqual(body["jobs"], [])


# ---------------- Step 5: 優先度・エージング・締切 ----------------

class TestPriority(ServerTestCase):
    env_extra = {"QUEUE_PRIORITY": "1", "QUEUE_VALIDATION": "enforce"}

    def test_priority_claimed_first(self):
        _, b1 = self.srv.submit("generate", {"prompt": "normal"})
        _, b2 = self.srv.submit("generate", {"prompt": "urgent"}, priority=1)
        code, job = self.srv.claim("worker-b")
        self.assertEqual(job["id"], b2["id"])
        code, job = self.srv.claim("worker-b")
        self.assertEqual(job["id"], b1["id"])

    def test_aging_promotes_old_job(self):
        _, b1 = self.srv.submit("generate", {"prompt": "fresh"})
        _, b2 = self.srv.submit("generate", {"prompt": "old"})
        # b2 を 31 分前に投入されたことにする（id は b2 の方が大きい）
        self.srv.sql("UPDATE jobs SET created_at=? WHERE id=?", (time.time() - 31 * 60, b2["id"]))
        code, job = self.srv.claim("worker-b")
        self.assertEqual(job["id"], b2["id"])

    def test_deadline_near_promotes(self):
        _, b1 = self.srv.submit("generate", {"prompt": "normal"})
        _, b2 = self.srv.submit("generate", {"prompt": "deadline"}, deadline_at=time.time() + 600)
        code, job = self.srv.claim("worker-b")
        self.assertEqual(job["id"], b2["id"])

    def test_expired_drop(self):
        _, b = self.srv.submit("generate", {"prompt": "stale"}, deadline_at=time.time() - 10, on_expire="drop")
        # claim の recycle で expired 化される（他に取るものがないので 204）
        code, _ = self.srv.claim("worker-b")
        self.assertEqual(code, 204)
        _, job = self.srv.get_job(b["id"])
        self.assertEqual(job["status"], "expired")

    def test_expired_escalate_default(self):
        _, b = self.srv.submit("generate", {"prompt": "late"}, deadline_at=time.time() - 10)
        code, job = self.srv.claim("worker-b")
        self.assertEqual(code, 200)  # 破棄されず急ぎとして取れる
        self.assertEqual(job["id"], b["id"])
        _, stored = self.srv.get_job(b["id"])
        self.assertEqual(stored["priority"], 1)

    def test_no_deadline_unaffected(self):
        _, b1 = self.srv.submit("generate", {"prompt": "a"})
        code, job = self.srv.claim("worker-b")
        self.assertEqual(job["id"], b1["id"])


# ---------------- Step 7: ルーティング・登録制・フェイルオーバー ----------------

class TestRoutes(ServerTestCase):
    env_extra = {"QUEUE_ROUTES": "1", "QUEUE_VALIDATION": "enforce"}

    def test_unregistered_worker_403(self):
        code, _ = self.srv.claim("nobody-01")
        self.assertEqual(code, 403)

    def test_worker_without_route_403(self):
        # 本番登録（2026-12-07 再同期）: WORKER_ROUTES に居ないワーカーは
        # ROUTES モードでは 403。worker-k は WORKER_KINDS のみに登録が
        # あり、段階導入（QUEUE_ROUTES_KINDS 指定時）の従来経路専用。
        # なお現行の本番登録には enabled=False のルートは存在しない
        code, body = self.srv.claim("worker-k")
        self.assertEqual(code, 403)
        self.assertIn("not registered", body["error"])

    def test_kind_restriction(self):
        self.srv.submit("classify", {"text": "t", "labels": ["a"]})
        code, _ = self.srv.claim("worker-a-01")
        self.assertEqual(code, 204)  # worker-a は generate 専用
        code, job = self.srv.claim("worker-e")
        self.assertEqual(code, 200)

    def test_codex01_claims_review_routes(self):
        # ROUTES モードでも worker-i が review を取れる（KIND_ORDER 登録の確認）
        self.srv.submit("review", {"text": "t"})
        code, job = self.srv.claim("worker-i")
        self.assertEqual(code, 200)
        self.assertEqual(job["kind"], "review")

    def test_alias_legacy_name_works(self):
        self.srv.submit("generate", {"prompt": "x"})
        code, job = self.srv.claim("worker-b")  # 旧名の別名
        self.assertEqual(code, 200)

    def test_last_seen_updated_on_empty_poll(self):
        code, _ = self.srv.claim("worker-e")
        self.assertEqual(code, 204)
        rows = self.srv.sql("SELECT last_seen FROM workers WHERE name='worker-e'")
        self.assertEqual(len(rows), 1)
        self.assertGreater(rows[0][0], time.time() - 60)

    def test_failover_when_primary_absent(self):
        # 主 (worker-f) が一度も来ていない → 副 (worker-e) が取れる
        self.srv.submit("classify", {"text": "t", "labels": ["a"]})
        code, job = self.srv.claim("worker-e")
        self.assertEqual(code, 200)

    def test_no_failover_when_primary_alive(self):
        code, _ = self.srv.claim("worker-f")  # 主がポーリング（last_seen 更新）
        self.assertEqual(code, 204)
        self.srv.submit("classify", {"text": "t", "labels": ["a"]})
        code, _ = self.srv.claim("worker-e")
        self.assertEqual(code, 204)  # 主が生きている間は副は取れない
        code, job = self.srv.claim("worker-f")
        self.assertEqual(code, 200)

    def test_failover_after_primary_goes_stale(self):
        self.srv.claim("worker-f")
        self.srv.sql("UPDATE workers SET last_seen=? WHERE name='worker-f'", (time.time() - 31 * 60,))
        self.srv.submit("classify", {"text": "t", "labels": ["a"]})
        code, job = self.srv.claim("worker-e")
        self.assertEqual(code, 200)


# ---------------- Step 8: クォータ連動 ----------------

class TestQuota(ServerTestCase):
    env_extra = {"QUEUE_ROUTES": "1", "QUEUE_QUOTA": "1", "QUEUE_VALIDATION": "enforce"}

    def _write_snapshot(self, snap):
        path = os.path.join(self.srv.dir, "quota_snapshot.json")
        with open(path, "w", encoding="utf-8") as f:
            json.dump(snap, f)

    def test_stale_snapshot_disables_rules(self):
        self._write_snapshot({"updated_at": time.time() - 7 * 3600,
                              "groq": {"daily_used": 9999, "daily_limit": 950}})
        self.srv.submit("classify", {"text": "t", "labels": ["a"]})
        code, job = self.srv.claim("worker-e")
        self.assertEqual(code, 200)  # 古い台帳では止めない（fail-open）

    def test_missing_snapshot_disables_rules(self):
        self.srv.submit("classify", {"text": "t", "labels": ["a"]})
        code, job = self.srv.claim("worker-e")
        self.assertEqual(code, 200)

    def test_groq_cap_blocks_and_fails_over(self):
        self._write_snapshot({"updated_at": time.time(),
                              "groq": {"daily_used": 900, "daily_limit": 950}})
        self.srv.submit("classify", {"text": "t", "labels": ["a"]})
        code, _ = self.srv.claim("worker-e")
        self.assertEqual(code, 204)  # 上限の 9 割超で groq は止まる
        code, job = self.srv.claim("worker-f")
        self.assertEqual(code, 200)  # 順序の先頭へ即フェイルオーバー

    def test_groq_under_cap_claims(self):
        self._write_snapshot({"updated_at": time.time(),
                              "groq": {"daily_used": 100, "daily_limit": 950}})
        self.srv.submit("classify", {"text": "t", "labels": ["a"]})
        code, job = self.srv.claim("worker-e")
        self.assertEqual(code, 200)

    def test_q2_inert_under_current_registrations(self):
        # Q2（Claude 使用率による降格）は第3ラウンドで pool='claude' へ一般化。
        # 本番登録では classify の順序に claude pool が居ないため、claude
        # スナップショットは classify の順序に影響しない（不発）。登録や
        # 実装が変わればこのテストが落ち、Q2 の扱いを見直す合図になる
        self._write_snapshot({"updated_at": time.time(),
                              "claude": {"usage_pct": 90, "reset_at": time.time() + 86400}})
        self.srv.claim("worker-f")  # 主の last_seen を新しくする
        self.srv.submit("classify", {"text": "t", "labels": ["a"]})
        code, _ = self.srv.claim("worker-d")
        self.assertEqual(code, 204)  # 主が前に居るため pixel は取れない
        code, _ = self.srv.claim("worker-e")
        self.assertEqual(code, 204)  # 副も主が生きている間は取れない


# ---------------- 監査修正 2026-12-04: 5点＋B＋C ----------------

class TestHealthState(ServerTestCase):
    env_extra = {"QUEUE_RETRY": "1"}

    def test_empty_queue_health(self):
        code, body = self.srv.raw("GET", "/health", auth=False)
        self.assertEqual(code, 200)
        self.assertIsNone(body["oldest_queued_age_sec"])
        self.assertEqual(body["queued"], 0)

    def test_counts_and_oldest_age(self):
        self.srv.submit("generate", {"prompt": "a"})
        _, b2 = self.srv.submit("generate", {"prompt": "b"})
        self.srv.sql("UPDATE jobs SET created_at=? WHERE id=?", (time.time() - 120, b2["id"]))
        code, body = self.srv.raw("GET", "/health", auth=False)
        self.assertEqual(body["queued"], 2)
        self.assertGreaterEqual(body["oldest_queued_age_sec"], 119)
        self.assertEqual(body["claimable"], 2)
        self.assertEqual(body["stale_claimed"], 0)

    def test_old_done_excluded_from_oldest(self):
        _, b = self.srv.submit("generate", {"prompt": "x"})
        self.srv.sql("UPDATE jobs SET status='done', created_at=? WHERE id=?", (time.time() - 9999, b["id"]))
        code, body = self.srv.raw("GET", "/health", auth=False)
        self.assertIsNone(body["oldest_queued_age_sec"])
        self.assertEqual(body["counts"].get("done"), 1)


class TestFencingEnforce(ServerTestCase):
    """① B1 B3 ⑤ + dot 障害テスト系列1・2（enforce モードで厳密照合）"""
    env_extra = {"QUEUE_FENCING": "enforce", "QUEUE_RETRY": "1", "QUEUE_VALIDATION": "enforce"}
    claim_timeout = "1"

    def _claim(self, worker="worker-e"):
        code, body = self.srv.submit("classify", {"text": "t", "labels": ["a"]})
        self.assertEqual(code, 201)
        code, job = self.srv.claim(worker)
        self.assertEqual(code, 200)
        self.assertIn("lease_id", job)
        self.assertIn("generation", job)
        return body["id"], job

    def test_correct_owner_and_lease_succeeds(self):
        jid, job = self._claim()
        code, _ = self.srv.result(jid, "done", {"label": "a"}, worker="worker-e", lease_id=job["lease_id"])
        self.assertEqual(code, 200)
        _, stored = self.srv.get_job(jid)
        self.assertEqual(stored["status"], "done")
        # B3: last_seen は報告者で更新される
        rows = self.srv.sql("SELECT last_seen FROM workers WHERE name='worker-e'")
        self.assertEqual(len(rows), 1)

    def test_wrong_worker_rejected_and_db_unchanged(self):
        jid, job = self._claim()
        code, _ = self.srv.result(jid, "done", {"label": "a"}, worker="worker-f", lease_id=job["lease_id"])
        self.assertEqual(code, 409)
        _, stored = self.srv.get_job(jid)
        self.assertEqual(stored["status"], "claimed")
        self.assertIsNone(stored["result"])

    def test_wrong_lease_rejected(self):
        jid, job = self._claim()
        code, _ = self.srv.result(jid, "done", {"label": "a"}, worker="worker-e", lease_id="deadbeef")
        self.assertEqual(code, 409)

    def test_missing_lease_rejected_in_enforce(self):
        jid, job = self._claim()
        code, _ = self.srv.result(jid, "done", {"label": "a"})
        self.assertEqual(code, 409)
        code, _ = self.srv.result(jid, "done", {"label": "a"}, worker="worker-e")
        self.assertEqual(code, 409)

    def test_wrong_generation_rejected(self):
        jid, job = self._claim()
        code, _ = self.srv.result(jid, "done", {"label": "a"}, worker="worker-e",
                                  lease_id=job["lease_id"], generation=job["generation"] + 9)
        self.assertEqual(code, 409)

    def test_stale_a_rejected_after_b_claims(self):
        # dot 系列1: A失効→B取得→Aの遅延通知は拒否、Bだけが完了できる
        jid, a = self._claim("worker-e")
        self.srv.sql("UPDATE jobs SET claimed_at=? WHERE id=?", (time.time() - 10, jid))
        code, b = self.srv.claim("worker-f")  # recycle されて B が取得
        self.assertEqual(code, 200)
        self.assertEqual(b["id"], jid)
        self.assertNotEqual(b["lease_id"], a["lease_id"])
        code, _ = self.srv.result(jid, "done", {"label": "stale"}, worker="worker-e", lease_id=a["lease_id"])
        self.assertEqual(code, 409)
        code, _ = self.srv.result(jid, "failed", {"error": "connection timed out"},
                                  worker="worker-e", lease_id=a["lease_id"])
        self.assertEqual(code, 409)
        _, stored = self.srv.get_job(jid)
        self.assertEqual(stored["status"], "claimed")  # B の claim は壊れていない
        code, _ = self.srv.result(jid, "done", {"label": "fresh"}, worker="worker-f", lease_id=b["lease_id"])
        self.assertEqual(code, 200)
        _, stored = self.srv.get_job(jid)
        self.assertEqual(stored["result"], {"label": "fresh"})

    def test_same_worker_old_generation_rejected(self):
        # Codex 指摘: 同じワーカーの再取得でも旧世代は拒否する
        jid, a = self._claim("worker-e")
        self.srv.sql("UPDATE jobs SET claimed_at=? WHERE id=?", (time.time() - 10, jid))
        code, b = self.srv.claim("worker-e")
        self.assertEqual(code, 200)
        self.assertGreater(b["generation"], a["generation"])
        code, _ = self.srv.result(jid, "done", {"label": "old"}, worker="worker-e", lease_id=a["lease_id"])
        self.assertEqual(code, 409)

    def test_done_resend_is_deduplicated_not_overwritten(self):
        # dot 系列2: コミット後の応答断→同一 done 再送で結果を上書きしない
        jid, job = self._claim()
        code, _ = self.srv.result(jid, "done", {"label": "a"}, worker="worker-e", lease_id=job["lease_id"])
        self.assertEqual(code, 200)
        code, body = self.srv.result(jid, "done", {"label": "a"}, worker="worker-e", lease_id=job["lease_id"])
        self.assertEqual(code, 200)
        self.assertTrue(body.get("deduplicated"))
        code, _ = self.srv.result(jid, "done", {"label": "DIFFERENT"}, worker="worker-e", lease_id=job["lease_id"])
        self.assertEqual(code, 409)
        _, stored = self.srv.get_job(jid)
        self.assertEqual(stored["result"], {"label": "a"})

    def test_done_visible_from_separate_connection_after_200(self):
        # ② 200 を受けた時点で別接続から done が見える（commit 済み）
        jid, job = self._claim()
        code, _ = self.srv.result(jid, "done", {"label": "a"}, worker="worker-e", lease_id=job["lease_id"])
        self.assertEqual(code, 200)
        rows = self.srv.sql("SELECT status FROM jobs WHERE id=?", (jid,))
        self.assertEqual(rows[0][0], "done")

    def test_failed_retry_does_not_rewind_done(self):
        # ⑤ done の後に遅い failed が来ても queued に戻らない
        jid, job = self._claim()
        self.srv.result(jid, "done", {"label": "a"}, worker="worker-e", lease_id=job["lease_id"])
        code, _ = self.srv.result(jid, "failed", {"error": "connection timed out"},
                                  worker="worker-e", lease_id=job["lease_id"])
        self.assertEqual(code, 409)
        _, stored = self.srv.get_job(jid)
        self.assertEqual(stored["status"], "done")


class TestLegacyTransitionCompat(ServerTestCase):
    """移行モード: 旧形式（worker/lease なし）の result は受理し、
    明示された不一致は拒否する。既存ワーカーの後方互換テスト"""
    env_extra = {"QUEUE_RETRY": "1"}

    def test_legacy_result_without_credentials_accepted(self):
        code, body = self.srv.submit("classify", {"text": "t", "labels": ["a"]})
        jid = body["id"]
        code, job = self.srv.claim("worker-e")
        self.assertEqual(code, 200)
        self.assertIn("lease_id", job)  # claim 応答には常に含まれる
        code, _ = self.srv.result(jid, "done", {"label": "a"})
        self.assertEqual(code, 200)

    def test_explicit_mismatch_rejected_even_in_transition(self):
        code, body = self.srv.submit("classify", {"text": "t", "labels": ["a"]})
        jid = body["id"]
        self.srv.claim("worker-e")
        code, _ = self.srv.result(jid, "done", {"label": "a"}, worker="worker-f", lease_id="x")
        self.assertEqual(code, 409)


class TestStaleAttempts(ServerTestCase):
    """③ + dot 系列3: stale 回収で attempts を数え上限で dead"""
    env_extra = {"QUEUE_RETRY": "1", "QUEUE_VALIDATION": "enforce"}
    claim_timeout = "1"

    def _submit_claim(self, **top):
        code, body = self.srv.submit("classify", {"text": "t", "labels": ["a"]}, **top)
        jid = body["id"]
        code, job = self.srv.claim("worker-e")
        self.assertEqual(code, 200)
        return jid

    def _make_stale(self, jid):
        self.srv.sql("UPDATE jobs SET claimed_at=? WHERE id=?", (time.time() - 10, jid))

    def test_stale_increments_attempts_and_records_error(self):
        jid = self._submit_claim()
        self._make_stale(jid)
        code, job = self.srv.claim("worker-e")  # recycle + 再取得
        self.assertEqual(code, 200)
        _, stored = self.srv.get_job(jid)
        self.assertEqual(stored["attempts"], 1)
        self.assertIn("claim timeout", stored["last_error"])

    def test_stale_at_max_attempts_goes_dead(self):
        jid = self._submit_claim(max_attempts=1)
        self._make_stale(jid)
        code, _ = self.srv.claim("worker-e")
        self.assertEqual(code, 204)  # dead になったので取れない
        _, stored = self.srv.get_job(jid)
        self.assertEqual(stored["status"], "dead")
        self.assertEqual(stored["attempts"], 1)
        self.assertIsNotNone(stored["finished_at"])

    def test_stale_and_failed_share_counter(self):
        jid = self._submit_claim(max_attempts=2)
        self._make_stale(jid)
        self.srv.claim("worker-e")  # stale で attempts=1, 再取得
        _, job = self.srv.get_job(jid)
        code, claimed = self.srv.raw("GET", "/jobs/next?worker=worker-e")
        self.srv.result(jid, "failed", {"error": "connection timed out"})
        _, stored = self.srv.get_job(jid)
        self.assertEqual(stored["attempts"], 2)
        self.assertEqual(stored["status"], "dead")

    def test_double_poll_counts_stale_once(self):
        jid = self._submit_claim()
        self._make_stale(jid)
        self.srv.claim("worker-f")
        self.srv.claim("worker-e")
        _, stored = self.srv.get_job(jid)
        self.assertEqual(stored["attempts"], 1)


class TestHeartbeat(ServerTestCase):
    """C1: リース延長と、送らない場合の従来回収（後方互換）"""
    env_extra = {"QUEUE_RETRY": "1"}
    claim_timeout = "2"

    def test_heartbeat_extends_claim(self):
        code, body = self.srv.submit("classify", {"text": "t", "labels": ["a"]})
        jid = body["id"]
        code, job = self.srv.claim("worker-e")
        self.assertEqual(code, 200)
        old = time.time() - 1.5
        self.srv.sql("UPDATE jobs SET claimed_at=? WHERE id=?", (old, jid))
        code, _ = self.srv.raw("POST", f"/jobs/{jid}/heartbeat",
                               {"worker": "worker-e", "lease_id": job["lease_id"]})
        self.assertEqual(code, 200)
        rows = self.srv.sql("SELECT claimed_at FROM jobs WHERE id=?", (jid,))
        self.assertGreater(rows[0][0], old + 1)

    def test_heartbeat_wrong_lease_409(self):
        code, body = self.srv.submit("classify", {"text": "t", "labels": ["a"]})
        jid = body["id"]
        self.srv.claim("worker-e")
        code, _ = self.srv.raw("POST", f"/jobs/{jid}/heartbeat",
                               {"worker": "worker-e", "lease_id": "nope"})
        self.assertEqual(code, 409)

    def test_no_heartbeat_still_recycled_by_timeout(self):
        code, body = self.srv.submit("classify", {"text": "t", "labels": ["a"]})
        jid = body["id"]
        self.srv.claim("worker-e")
        self.srv.sql("UPDATE jobs SET claimed_at=? WHERE id=?", (time.time() - 10, jid))
        code, job = self.srv.claim("worker-f")
        self.assertEqual(code, 200)
        self.assertEqual(job["id"], jid)


class TestIdempotency(ServerTestCase):
    """C2: idempotency_key の二重登録防止と後方互換"""
    env_extra = {}

    def test_same_key_returns_same_id(self):
        code1, b1 = self.srv.submit("generate", {"prompt": "x"}, idempotency_key="key-1")
        self.assertEqual(code1, 201)
        code2, b2 = self.srv.submit("generate", {"prompt": "x"}, idempotency_key="key-1")
        self.assertEqual(code2, 200)
        self.assertEqual(b2["id"], b1["id"])
        self.assertTrue(b2.get("deduplicated"))
        rows = self.srv.sql("SELECT COUNT(*) FROM jobs")
        self.assertEqual(rows[0][0], 1)

    def test_no_key_still_duplicates_as_before(self):
        self.assertEqual(self.srv.submit("generate", {"prompt": "x"})[0], 201)
        self.assertEqual(self.srv.submit("generate", {"prompt": "x"})[0], 201)
        rows = self.srv.sql("SELECT COUNT(*) FROM jobs")
        self.assertEqual(rows[0][0], 2)

    def test_different_keys_create_separate_jobs(self):
        self.srv.submit("generate", {"prompt": "x"}, idempotency_key="k-a")
        self.srv.submit("generate", {"prompt": "x"}, idempotency_key="k-b")
        rows = self.srv.sql("SELECT COUNT(*) FROM jobs")
        self.assertEqual(rows[0][0], 2)


class TestUnknownWorkerAlways(ServerTestCase):
    """C3: ROUTES 無効時も未登録は 403、既存ワーカーは継続利用できる"""
    env_extra = {}

    def test_unknown_literal_403(self):
        code, _ = self.srv.raw("GET", "/jobs/next?worker=unknown")
        self.assertEqual(code, 403)

    def test_unregistered_403(self):
        code, _ = self.srv.claim("totally-new-worker")
        self.assertEqual(code, 403)

    def test_mac_worker_still_claims(self):
        # 本番実績ワーカー worker-c（登録漏れを監査で追加）の継続利用。
        # 2026-12-07 本人決定で生成は worker-a に一本化され Mac は generate
        # から除外されたため、generate は取れず classify は取れることを確認
        self.srv.submit("generate", {"prompt": "x"})
        code, _ = self.srv.claim("worker-c")
        self.assertEqual(code, 204)
        self.srv.submit("classify", {"text": "t", "labels": ["a"]})
        code, job = self.srv.claim("worker-c")
        self.assertEqual(code, 200)

    def test_alias_kind_restriction_preserved_v1(self):
        # 回帰防止: ROUTES 無効時、別名 worker-b の種類制限（generate のみ）が
        # 正規化で広がって summary を取ってしまわないこと
        self.srv.submit("summary", {"text": "t"})
        code, _ = self.srv.claim("worker-b")
        self.assertEqual(code, 204)
        code, job = self.srv.claim("worker-e")
        self.assertEqual(code, 200)

    def test_existing_workers_still_claim(self):
        self.srv.submit("generate", {"prompt": "x"})
        code, _ = self.srv.claim("worker-b")
        self.assertEqual(code, 200)
        self.srv.submit("classify", {"text": "t", "labels": ["a"]})
        code, _ = self.srv.claim("worker-d")
        self.assertEqual(code, 200)

    def test_codex01_review_only(self):
        # worker-i（2026-12-05 登録）は review 専用。他 kind は取れず、
        # 既存ワーカーは review を取れない（制限の相互非干渉）
        self.srv.submit("review", {"text": "t"})
        code, _ = self.srv.claim("worker-e")
        self.assertEqual(code, 204)
        code, job = self.srv.claim("worker-i")
        self.assertEqual(code, 200)
        self.assertEqual(job["kind"], "review")
        self.srv.submit("generate", {"prompt": "x"})
        code, _ = self.srv.claim("worker-i")
        self.assertEqual(code, 204)


class TestErrorClassificationC4(ServerTestCase):
    """C4: 本文中の数字で誤判定しない／構造化フィールド優先"""
    env_extra = {"QUEUE_RETRY": "1", "QUEUE_VALIDATION": "enforce"}

    def _fail_with(self, result):
        code, body = self.srv.submit("classify", {"text": "t", "labels": ["a"]})
        jid = body["id"]
        self.srv.claim("worker-e")
        self.srv.result(jid, "failed", result)
        _, job = self.srv.get_job(jid)
        return job

    def test_1500_tokens_not_transient(self):
        job = self._fail_with({"error": "used 1500 tokens in this request"})
        self.assertEqual(job["error_class"], "unknown")

    def test_structured_http_status_transient(self):
        job = self._fail_with({"error": "upstream failed", "http_status": 503})
        self.assertEqual(job["error_class"], "transient")

    def test_structured_http_status_permanent(self):
        job = self._fail_with({"error": "rejected", "http_status": 403})
        self.assertEqual(job["error_class"], "permanent")
        self.assertEqual(job["status"], "dead")

    def test_standalone_500_is_transient(self):
        job = self._fail_with({"error": "server replied 500"})
        self.assertEqual(job["error_class"], "transient")

    def test_connection_still_transient(self):
        job = self._fail_with({"error": "[WinError 10061] connection refused"})
        self.assertEqual(job["error_class"], "transient")


class TestHealthDbDown(ServerTestCase):
    """dot 系列4: DB断のとき /health は正常を返さない（503）"""
    env_extra = {}

    def test_health_503_when_db_unreadable(self):
        # DB ファイルをディレクトリに差し替え、接続を失敗させる
        for suffix in ("", "-wal", "-shm"):
            p = self.srv.db_path + suffix
            if os.path.exists(p):
                os.remove(p)
        os.mkdir(self.srv.db_path)
        try:
            code, body = self.srv.raw("GET", "/health", auth=False)
            self.assertEqual(code, 503)
            self.assertFalse(body["ok"])
        finally:
            os.rmdir(self.srv.db_path)


# ---------------- 設計追補 D-20261207-1: 書き込みガード ----------------

class TestWriteGuard(ServerTestCase):
    """D-20261207-1: 書き込みジョブの stale claim は自動再実行せず hold へ"""
    env_extra = {"QUEUE_WRITE_GUARD": "1", "QUEUE_RETRY": "1"}
    claim_timeout = "1"

    def _make_stale(self, jid):
        self.srv.sql("UPDATE jobs SET claimed_at=? WHERE id=?", (time.time() - 10, jid))

    def test_write_job_held_not_requeued(self):
        code, body = self.srv.submit("generate", {"prompt": "x"}, side_effect="write")
        jid = body["id"]
        code, job = self.srv.claim("worker-b")
        self.assertEqual(code, 200)
        self._make_stale(jid)
        # 次の claim で回収が走るが、書き込みジョブは再配布されない
        code, _ = self.srv.claim("worker-b")
        self.assertEqual(code, 204)
        code, job = self.srv.get_job(jid)
        self.assertEqual(job["status"], "hold")
        self.assertIn("outcome unknown", job["last_error"])

    def test_read_job_recycles_as_before(self):
        code, body = self.srv.submit("generate", {"prompt": "x"}, side_effect="read")
        jid = body["id"]
        self.srv.claim("worker-b")
        self._make_stale(jid)
        code, job = self.srv.claim("worker-b")
        self.assertEqual(code, 200)
        self.assertEqual(job["id"], jid)

    def test_undeclared_job_defaults_to_write_and_held(self):
        # 第2ラウンド（Q-20261207-11 duet／gemini 指摘）: 未申告は安全側の
        # write 扱い。申告漏れでガードを素通りさせない
        code, body = self.srv.submit("generate", {"prompt": "x"})
        jid = body["id"]
        _, stored = self.srv.get_job(jid)
        self.assertEqual(stored["side_effect"], "write")
        self.srv.claim("worker-b")
        self._make_stale(jid)
        code, _ = self.srv.claim("worker-b")
        self.assertEqual(code, 204)  # 再配布されず hold へ
        _, stored = self.srv.get_job(jid)
        self.assertEqual(stored["status"], "hold")

    def test_hold_requeue_returns_to_queued(self):
        code, body = self.srv.submit("generate", {"prompt": "x"}, side_effect="write")
        jid = body["id"]
        self.srv.claim("worker-b")
        self._make_stale(jid)
        self.srv.claim("worker-b")  # 回収を走らせる
        code, _ = self.srv.raw("POST", f"/jobs/{jid}/requeue",
                               {"actor": "op", "reason": "outcome verified, safe to retry"})
        self.assertEqual(code, 200)
        code, job = self.srv.get_job(jid)
        self.assertEqual(job["status"], "queued")
        code, job = self.srv.claim("worker-b")
        self.assertEqual(code, 200)
        self.assertEqual(job["id"], jid)

    def test_hold_listed_by_status(self):
        code, body = self.srv.submit("generate", {"prompt": "x"}, side_effect="write")
        jid = body["id"]
        self.srv.claim("worker-b")
        self._make_stale(jid)
        self.srv.claim("worker-b")
        code, body = self.srv.raw("GET", "/jobs?status=hold")
        self.assertEqual(code, 200)
        self.assertEqual([j["id"] for j in body["jobs"]], [jid])


class TestWriteGuardOff(ServerTestCase):
    """D-20261207-1: ガード無効時は書き込みジョブも従来どおり回収される（後方互換）"""
    env_extra = {}
    claim_timeout = "1"

    def test_write_job_recycled_when_guard_off(self):
        code, body = self.srv.submit("generate", {"prompt": "x"}, side_effect="write")
        jid = body["id"]
        self.srv.claim("worker-b")
        self.srv.sql("UPDATE jobs SET claimed_at=? WHERE id=?", (time.time() - 10, jid))
        code, job = self.srv.claim("worker-b")
        self.assertEqual(code, 200)
        self.assertEqual(job["id"], jid)


class TestHeartbeatState(ServerTestCase):
    """D-20261207-1: ハートビートの状態分離（生存／進捗／外部待ち／人間待ち）"""
    env_extra = {"QUEUE_RETRY": "1"}
    claim_timeout = "60"

    def _claimed(self):
        code, body = self.srv.submit("classify", {"text": "t", "labels": ["a"]})
        jid = body["id"]
        code, job = self.srv.claim("worker-e")
        self.assertEqual(code, 200)
        return jid, job

    def test_state_recorded_on_worker(self):
        jid, job = self._claimed()
        code, body = self.srv.raw("POST", f"/jobs/{jid}/heartbeat",
                                  {"worker": "worker-e", "lease_id": job["lease_id"],
                                   "state": "waiting_human"})
        self.assertEqual(code, 200)
        self.assertEqual(body["state"], "waiting_human")
        rows = self.srv.sql("SELECT last_state FROM workers WHERE name='worker-e'")
        self.assertEqual(rows[0][0], "waiting_human")

    def test_invalid_state_400(self):
        jid, job = self._claimed()
        code, _ = self.srv.raw("POST", f"/jobs/{jid}/heartbeat",
                               {"worker": "worker-e", "lease_id": job["lease_id"],
                                "state": "dead"})
        self.assertEqual(code, 400)

    def test_no_state_still_accepted(self):
        jid, job = self._claimed()
        code, body = self.srv.raw("POST", f"/jobs/{jid}/heartbeat",
                                  {"worker": "worker-e", "lease_id": job["lease_id"]})
        self.assertEqual(code, 200)
        self.assertIsNone(body["state"])


class TestMetrics(ServerTestCase):
    """D-20261207-5: 種別ごとの計測（待ち時間・処理時間・失敗率）"""
    env_extra = {}

    def test_metrics_empty(self):
        code, body = self.srv.raw("GET", "/metrics")
        self.assertEqual(code, 200)
        self.assertTrue(body["ok"])
        self.assertEqual(body["kinds"], {})

    def test_metrics_counts_and_rates(self):
        code, b1 = self.srv.submit("generate", {"prompt": "a"})
        code, job = self.srv.claim("worker-b")
        self.assertEqual(code, 200)
        self.srv.result(b1["id"], "done", {"ok": True})
        code, b2 = self.srv.submit("classify", {"text": "t", "labels": ["x"]})
        code, job2 = self.srv.claim("worker-e")
        self.assertEqual(code, 200)
        self.srv.result(b2["id"], "failed", {"error": "boom"})
        self.srv.submit("generate", {"prompt": "still queued"})
        code, body = self.srv.raw("GET", "/metrics")
        self.assertEqual(code, 200)
        gen = body["kinds"]["generate"]
        self.assertEqual(gen["counts"].get("done"), 1)
        self.assertEqual(gen["counts"].get("queued"), 1)
        self.assertEqual(gen["failure_rate"], 0.0)
        self.assertIsNotNone(gen["avg_wait_sec"])
        self.assertIsNotNone(gen["avg_duration_sec"])
        cls = body["kinds"]["classify"]
        self.assertEqual(cls["counts"].get("failed"), 1)
        self.assertEqual(cls["failure_rate"], 1.0)

    def test_metrics_requires_auth(self):
        code, _ = self.srv.raw("GET", "/metrics", auth=False)
        self.assertEqual(code, 401)


# ---------------- D-20261207-2: 割り振り判定失敗は提案扱い（hold） ----------------

class TestProposalHold(ServerTestCase):
    """D-20261207-2: 引き受け手が構成上存在しない kind は既定実行に流さず
    hold（提案扱い）へ送り、人の判断に回す。本番と同じ段階導入の構成で検証"""
    env_extra = {"QUEUE_PROPOSAL_HOLD": "1", "QUEUE_ROUTES": "1",
                 "QUEUE_ROUTES_KINDS": "classify,summary"}

    def _poll(self):
        # claim の副作用（recycle_stale → proposal_sweep）で hold 化が走る
        self.srv.claim("worker-a")

    def test_unroutable_kind_held_as_proposal(self):
        code, body = self.srv.submit("nosuchkind", {"x": 1})
        self.assertEqual(code, 201)
        self._poll()
        _, stored = self.srv.get_job(body["id"])
        self.assertEqual(stored["status"], "hold")
        self.assertEqual(stored["error_class"], "proposal")

    def test_routable_routed_kind_not_held(self):
        code, body = self.srv.submit("classify", {"text": "t", "labels": ["a"]})
        self._poll()
        _, stored = self.srv.get_job(body["id"])
        self.assertEqual(stored["status"], "queued")
        code, job = self.srv.claim("worker-e")
        self.assertEqual(code, 200)
        self.assertEqual(job["id"], body["id"])

    def test_routable_legacy_kind_not_held(self):
        # 段階導入の対象外 kind は WORKER_KINDS に引き受け手が居れば対象外
        code, body = self.srv.submit("consult", {"text": "t"})
        self._poll()
        _, stored = self.srv.get_job(body["id"])
        self.assertEqual(stored["status"], "queued")
        code, job = self.srv.claim("worker-h")
        self.assertEqual(code, 200)
        self.assertEqual(job["id"], body["id"])

    def test_proposal_hold_requeue(self):
        code, body = self.srv.submit("nosuchkind", {"x": 1})
        self._poll()
        code, _ = self.srv.raw("POST", f"/jobs/{body['id']}/requeue",
                               {"actor": "op", "reason": "proposal accepted manually"})
        self.assertEqual(code, 200)
        _, stored = self.srv.get_job(body["id"])
        self.assertEqual(stored["status"], "queued")


class TestProposalHoldOff(ServerTestCase):
    """D-20261207-2: フラグ off では従来どおり滞留するだけ（後方互換）"""
    env_extra = {"QUEUE_ROUTES": "1", "QUEUE_ROUTES_KINDS": "classify,summary"}

    def test_unroutable_kind_stays_queued_when_off(self):
        code, body = self.srv.submit("nosuchkind", {"x": 1})
        self.srv.claim("worker-a")
        _, stored = self.srv.get_job(body["id"])
        self.assertEqual(stored["status"], "queued")


class TestMetricsRound2(ServerTestCase):
    """D-20261207-5 追加分: hold の見える化・分位点・締切遵守率"""
    env_extra = {"QUEUE_WRITE_GUARD": "1", "QUEUE_RETRY": "1"}
    claim_timeout = "1"

    def test_metrics_hold_summary(self):
        code, body = self.srv.submit("generate", {"prompt": "x"}, side_effect="write")
        jid = body["id"]
        self.srv.claim("worker-b")
        self.srv.sql("UPDATE jobs SET claimed_at=? WHERE id=?", (time.time() - 10, jid))
        self.srv.claim("worker-b")  # 回収で hold 化
        code, body = self.srv.raw("GET", "/metrics")
        self.assertEqual(code, 200)
        self.assertEqual(body["hold"]["count"], 1)
        self.assertIsNotNone(body["hold"]["oldest_age_sec"])
        self.assertEqual(body["kinds"]["generate"]["counts"].get("hold"), 1)

    def test_metrics_percentiles_and_deadline_compliance(self):
        _, b1 = self.srv.submit("generate", {"prompt": "a"}, deadline_at=time.time() + 3600)
        code, job = self.srv.claim("worker-b")
        self.srv.result(b1["id"], "done", {"ok": True})
        _, b2 = self.srv.submit("generate", {"prompt": "b"}, deadline_at=time.time() - 5)
        code, job = self.srv.claim("worker-b")
        self.srv.result(b2["id"], "done", {"ok": True})
        code, body = self.srv.raw("GET", "/metrics")
        gen = body["kinds"]["generate"]
        self.assertEqual(gen["deadline_n"], 2)
        self.assertEqual(gen["deadline_compliance_rate"], 0.5)
        self.assertIsNotNone(gen["wait_p50_sec"])
        self.assertIsNotNone(gen["wait_p95_sec"])
        self.assertGreaterEqual(gen["wait_p95_sec"], gen["wait_p50_sec"])

    def test_metrics_no_deadline_rate_none(self):
        _, b1 = self.srv.submit("generate", {"prompt": "a"})
        code, job = self.srv.claim("worker-b")
        self.srv.result(b1["id"], "done", {"ok": True})
        code, body = self.srv.raw("GET", "/metrics")
        gen = body["kinds"]["generate"]
        self.assertNotIn("deadline_compliance_rate", gen)
        self.assertEqual(body["hold"]["count"], 0)
        self.assertIsNone(body["hold"]["oldest_age_sec"])


# ---------------- 第3ラウンド（Q-20261207-12） ----------------
# 第4ラウンド配備時（2026-12-07）に本番ファイル（md5 6ec80885…）と diff
# して差分を解消済み（worker_pool の優先順、q2_inert_warning の戻り値型、
# definitions の英語版など）。以下はその解消後のテストである。

def _load_server_module(env_overrides=None):
    """サーバーモジュールをテストプロセス内で読み込む（単体テスト用）。"""
    import importlib.util
    env = {"QUEUE_TOKEN": TOKEN, "QUEUE_DB": ":memory:"}
    if env_overrides:
        env.update(env_overrides)
    old = {k: os.environ.get(k) for k in env}
    os.environ.update(env)
    try:
        spec = importlib.util.spec_from_file_location("queue_server_v2_mod", SERVER)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        return mod
    finally:
        for k, v in old.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v


class TestD3Minimal(ServerTestCase):
    """D-20261207-3 最小版（第3ラウンド）: hold 復帰は承認記録が必須"""
    env_extra = {"QUEUE_WRITE_GUARD": "1", "QUEUE_RETRY": "1"}
    claim_timeout = "1"

    def _held_job(self):
        code, body = self.srv.submit("generate", {"prompt": "x"}, side_effect="write")
        jid = body["id"]
        self.srv.claim("worker-b")
        self.srv.sql("UPDATE jobs SET claimed_at=? WHERE id=?", (time.time() - 10, jid))
        self.srv.claim("worker-b")  # 回収で hold 化
        _, stored = self.srv.get_job(jid)
        self.assertEqual(stored["status"], "hold")
        return jid

    def test_hold_requeue_without_actor_400(self):
        jid = self._held_job()
        code, _ = self.srv.raw("POST", f"/jobs/{jid}/requeue", {"reason": "r"})
        self.assertEqual(code, 400)

    def test_hold_requeue_without_reason_400(self):
        jid = self._held_job()
        code, _ = self.srv.raw("POST", f"/jobs/{jid}/requeue", {"actor": "op"})
        self.assertEqual(code, 400)

    def test_hold_requeue_with_record_logged(self):
        jid = self._held_job()
        code, body = self.srv.raw("POST", f"/jobs/{jid}/requeue",
                                  {"actor": "op", "reason": "outcome verified"})
        self.assertEqual(code, 200)
        self.assertEqual(body["from_status"], "hold")
        rows = self.srv.sql("SELECT job_id, actor, reason, from_status FROM requeue_log WHERE job_id=?", (jid,))
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0], (jid, "op", "outcome verified", "hold"))


class TestWriteGuardRoundTrip(ServerTestCase):
    """第3ラウンド: 回収→hold→requeue→再 claim→done の全経路と、
    requeue 後もフェンシングと冪等キーが効くこと"""
    env_extra = {"QUEUE_WRITE_GUARD": "1", "QUEUE_RETRY": "1", "QUEUE_FENCING": "enforce"}
    claim_timeout = "1"

    def test_round_trip_with_fencing_and_idempotency(self):
        code, body = self.srv.submit("generate", {"prompt": "x"}, side_effect="write",
                                     idempotency_key="rt-1")
        jid = body["id"]
        code, job = self.srv.claim("worker-b")
        self.assertEqual(code, 200)
        old_lease = job["lease_id"]
        self.srv.sql("UPDATE jobs SET claimed_at=? WHERE id=?", (time.time() - 10, jid))
        code, _ = self.srv.claim("worker-b")
        self.assertEqual(code, 204)
        _, stored = self.srv.get_job(jid)
        self.assertEqual(stored["status"], "hold")
        # 記録なしの復帰は 400
        code, _ = self.srv.raw("POST", f"/jobs/{jid}/requeue", {})
        self.assertEqual(code, 400)
        code, _ = self.srv.raw("POST", f"/jobs/{jid}/requeue",
                               {"actor": "op", "reason": "verified"})
        self.assertEqual(code, 200)
        code, job2 = self.srv.claim("worker-b")
        self.assertEqual(code, 200)
        self.assertEqual(job2["id"], jid)
        # 旧世代・旧リースの result は拒否される
        code, _ = self.srv.result(jid, "done", {"out": 1}, worker="worker-b", lease_id=old_lease)
        self.assertEqual(code, 409)
        code, _ = self.srv.result(jid, "done", {"out": 1}, worker="worker-b", lease_id=job2["lease_id"])
        self.assertEqual(code, 200)
        # 同一冪等キーの再送は重複排除される
        code, body2 = self.srv.submit("generate", {"prompt": "x"}, side_effect="write",
                                      idempotency_key="rt-1")
        self.assertEqual(code, 200)
        self.assertEqual(body2["id"], jid)
        self.assertTrue(body2.get("deduplicated"))


class TestQ2Pool(unittest.TestCase):
    """第3ラウンド: Q2 の対象を名前ハードコードから pool='claude' へ一般化"""

    def test_q2_targets_current_registrations(self):
        mod = _load_server_module()
        self.assertEqual(mod.q2_targets(), [("consult", "worker-h")])

    def test_worker_pool_resolution(self):
        # 第4ラウンドの差分解消で移植（repo main の同名テスト）: 再構成版に
        # 欠けていた worker_pool の解決テスト。ROUTES 優先・補完表・別名の
        # 正規化・未知ワーカーの 4 点を固定する。
        mod = _load_server_module()
        self.assertEqual(mod.worker_pool("worker-h"), "claude")          # ROUTES の pool
        self.assertEqual(mod.worker_pool("worker-k"), "claude")  # 補完表（同じ Claude 枠）
        self.assertEqual(mod.worker_pool("worker-e"), "groq")
        self.assertEqual(mod.worker_pool("worker-b"), "local")         # 別名は正規化して解決
        self.assertIsNone(mod.worker_pool("nosuchworker"))

    def test_effective_order_demotes_claude_pool_when_over_80(self):
        mod = _load_server_module()
        mod.KIND_ORDER = {"consult": ["worker-h", "worker-i"]}
        snap = {"claude": {"usage_pct": 90, "reset_at": time.time() + 86400}}
        self.assertEqual(mod.effective_order("consult", snap), ["worker-i", "worker-h"])

    def test_effective_order_promotes_claude_pool_near_reset(self):
        mod = _load_server_module()
        mod.KIND_ORDER = {"consult": ["worker-i", "worker-h"]}
        snap = {"claude": {"usage_pct": 10, "reset_at": time.time() + 3600}}
        self.assertEqual(mod.effective_order("consult", snap), ["worker-h", "worker-i"])

    def test_q2_inert_warning_when_no_targets(self):
        # 第4ラウンドの差分解消（2026-12-07）: 本番（第3ラウンド）は警告文を
        # 返す API で、呼び出し側（__main__、QUEUE_QUOTA 有効時）が stderr
        # へ出す。再構成版の「関数内で print」から本番 API へ差し戻した。
        mod = _load_server_module()
        mod.KIND_ORDER = {}
        warn = mod.q2_inert_warning()
        self.assertIsNotNone(warn)
        self.assertIn("QUEUE_Q2_WARN", warn)
        # 対象があるときは警告なし
        mod.KIND_ORDER = {"consult": ["worker-h"]}
        self.assertIsNone(mod.q2_inert_warning())


class TestProposalConsistency(ServerTestCase):
    """第3ラウンド: D2 判定（kind_routable）と claim 経路の一致を固定"""
    env_extra = {"QUEUE_PROPOSAL_HOLD": "1", "QUEUE_ROUTES": "1",
                 "QUEUE_ROUTES_KINDS": "classify,summary"}

    def test_registered_kinds_not_held(self):
        for kind, payload in (("generate", {"prompt": "x"}),
                              ("classify", {"text": "t", "labels": ["a"]}),
                              ("summary", {"text": "t"}),
                              ("review", {"text": "t"}),
                              ("consult", {"text": "t"})):
            code, body = self.srv.submit(kind, payload)
            self.assertEqual(code, 201)
        self.srv.claim("worker-a")  # sweep を走らせる（generate 1件は取られる）
        rows = self.srv.sql("SELECT kind, status FROM jobs")
        self.assertEqual(len(rows), 5)
        # 引き受け手のある kind は hold にならない（queued のままか、claim 済み）
        self.assertTrue(all(s in ("queued", "claimed") for _, s in rows))
        self.assertFalse(any(s == "hold" for _, s in rows))

    def test_kind_routable_matches_claim_path(self):
        mod = _load_server_module()
        kinds = ["generate", "classify", "summary", "review", "consult", "nosuchkind"]
        for routes, kinds_env in ((False, ""), (True, ""), (True, "classify,summary")):
            mod.ROUTES = routes
            mod.ROUTES_KINDS = {k for k in kinds_env.split(",") if k}
            reachable = set()
            if routes and not mod.ROUTES_KINDS:
                for r in mod.WORKER_ROUTES.values():
                    if r["enabled"]:
                        reachable |= set(r["kinds"])
            elif routes:
                for r in mod.WORKER_ROUTES.values():
                    if r["enabled"]:
                        reachable |= set(r["kinds"]) & mod.ROUTES_KINDS
                for ks in mod.WORKER_KINDS.values():
                    reachable |= set(ks) - mod.ROUTES_KINDS
            else:
                for ks in mod.WORKER_KINDS.values():
                    reachable |= set(ks)
            for kind in kinds:
                self.assertEqual(mod.kind_routable(kind), kind in reachable,
                                 f"routes={routes} kinds={kinds_env!r} kind={kind}")


class TestMetricsDefinitions(ServerTestCase):
    """第3ラウンド: /metrics 応答に指標の定義を含める"""
    env_extra = {}

    def test_definitions_present(self):
        code, body = self.srv.raw("GET", "/metrics")
        self.assertEqual(code, 200)
        defs = body["definitions"]
        for key in ("wait_sec", "duration_sec", "failure_rate",
                    "deadline_compliance_rate"):
            self.assertIn(key, defs)
        self.assertIn("hold", defs["deadline_compliance_rate"])


# ---------------- 第4ラウンド（Q-20261207-13） ----------------

class TestRequeueAdmin(ServerTestCase):
    """第4ラウンド (1a): requeue は管理者トークンでのみ受理する"""
    env_extra = {"QUEUE_RETRY": "1", "QUEUE_WRITE_GUARD": "1",
                 "QUEUE_ADMIN_TOKEN": "admin-token"}

    def _dead_job(self):
        code, body = self.srv.submit("classify", {"text": "t", "labels": ["a"]})
        jid = body["id"]
        self.srv.claim("worker-e")
        self.srv.result(jid, "failed", {"error": "invalid request"})
        return jid

    def test_worker_token_requeue_401(self):
        jid = self._dead_job()
        code, _ = self.srv.raw("POST", f"/jobs/{jid}/requeue",
                               {"actor": "op", "reason": "retry"})
        self.assertEqual(code, 401)

    def test_admin_token_without_actor_400(self):
        jid = self._dead_job()
        code, _ = self.srv.raw("POST", f"/jobs/{jid}/requeue",
                               {"reason": "retry"}, token="admin-token")
        self.assertEqual(code, 400)

    def test_admin_token_with_record_200(self):
        jid = self._dead_job()
        code, body = self.srv.raw("POST", f"/jobs/{jid}/requeue",
                                  {"actor": "op", "reason": "retry"}, token="admin-token")
        self.assertEqual(code, 200)
        rows = self.srv.sql("SELECT actor, from_status FROM requeue_log WHERE job_id=?", (jid,))
        self.assertEqual(rows, [("op", "dead")])


class TestRequeueDeadRecord(ServerTestCase):
    """第4ラウンド (1b): dead 復帰にも承認記録を必須化し、記録を残す"""
    env_extra = {"QUEUE_RETRY": "1"}

    def _dead_job(self):
        code, body = self.srv.submit("classify", {"text": "t", "labels": ["a"]})
        jid = body["id"]
        self.srv.claim("worker-e")
        self.srv.result(jid, "failed", {"error": "invalid request"})
        return jid

    def test_dead_requeue_without_record_400(self):
        jid = self._dead_job()
        for body in ({}, {"actor": "op"}, {"reason": "r"}):
            code, _ = self.srv.raw("POST", f"/jobs/{jid}/requeue", body)
            self.assertEqual(code, 400)
        _, stored = self.srv.get_job(jid)
        self.assertEqual(stored["status"], "dead")
        rows = self.srv.sql("SELECT COUNT(*) FROM requeue_log")
        self.assertEqual(rows[0][0], 0)

    def test_dead_requeue_with_record_logged(self):
        jid = self._dead_job()
        code, body = self.srv.raw("POST", f"/jobs/{jid}/requeue",
                                  {"actor": "op", "reason": "fixed upstream"})
        self.assertEqual(code, 200)
        self.assertEqual(body["from_status"], "dead")
        rows = self.srv.sql("SELECT job_id, actor, reason, from_status FROM requeue_log WHERE job_id=?", (jid,))
        self.assertEqual(rows, [(jid, "op", "fixed upstream", "dead")])


class TestRequeueAtomicity(ServerTestCase):
    """第4ラウンド (1c): 記録と遷移の原子性・二重復帰の防止"""
    env_extra = {"QUEUE_WRITE_GUARD": "1", "QUEUE_RETRY": "1", "QUEUE_PROPOSAL_HOLD": "1"}
    claim_timeout = "1"

    def _held_job(self):
        code, body = self.srv.submit("generate", {"prompt": "x"}, side_effect="write")
        jid = body["id"]
        self.srv.claim("worker-b")
        self.srv.sql("UPDATE jobs SET claimed_at=? WHERE id=?", (time.time() - 10, jid))
        self.srv.claim("worker-b")
        return jid

    def _requeue(self, jid):
        return self.srv.raw("POST", f"/jobs/{jid}/requeue",
                            {"actor": "op", "reason": "verified"})

    def test_double_requeue_second_409_and_single_log(self):
        jid = self._held_job()
        code, _ = self._requeue(jid)
        self.assertEqual(code, 200)
        code, _ = self._requeue(jid)
        self.assertEqual(code, 409)
        rows = self.srv.sql("SELECT COUNT(*) FROM requeue_log WHERE job_id=?", (jid,))
        self.assertEqual(rows[0][0], 1)
        _, stored = self.srv.get_job(jid)
        self.assertEqual(stored["status"], "queued")

    def test_concurrent_requeue_single_winner(self):
        jid = self._held_job()
        results = []

        def call():
            results.append(self._requeue(jid)[0])

        threads = [threading.Thread(target=call) for _ in range(2)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(sorted(results), [200, 409])
        rows = self.srv.sql("SELECT COUNT(*) FROM requeue_log WHERE job_id=?", (jid,))
        self.assertEqual(rows[0][0], 1)

    def test_hold_never_becomes_dead_via_recycle(self):
        # hold→dead の迂回経路が存在しないこと：回収は claimed 行だけを
        # 対象にするため、hold は何度回収が走っても hold のまま
        jid = self._held_job()
        for _ in range(3):
            self.srv.claim("worker-b")
            _, stored = self.srv.get_job(jid)
            self.assertEqual(stored["status"], "hold")
        rows = self.srv.sql("SELECT COUNT(*) FROM requeue_log WHERE job_id=?", (jid,))
        self.assertEqual(rows[0][0], 0)


class TestIdempotencyWarn(ServerTestCase):
    """第4ラウンド (3): 書き込みジョブの冪等キー — warn は受理して数える"""
    env_extra = {"QUEUE_WRITE_GUARD": "1", "QUEUE_IDEMPOTENCY": "warn"}

    def test_warn_accepts_write_without_key_and_counts(self):
        code, _ = self.srv.submit("generate", {"prompt": "x"}, side_effect="write")
        self.assertEqual(code, 201)
        code, body = self.srv.raw("GET", "/metrics")
        self.assertEqual(body["idempotency"]["missing_key_warn_count"], 1)
        # 読み取りは対象外で数えない
        code, _ = self.srv.submit("generate", {"prompt": "y"}, side_effect="read")
        self.assertEqual(code, 201)
        code, body = self.srv.raw("GET", "/metrics")
        self.assertEqual(body["idempotency"]["missing_key_warn_count"], 1)
        # キー付きは数えない
        code, _ = self.srv.submit("generate", {"prompt": "z"}, side_effect="write",
                                  idempotency_key="k-1")
        self.assertEqual(code, 201)
        code, body = self.srv.raw("GET", "/metrics")
        self.assertEqual(body["idempotency"]["missing_key_warn_count"], 1)


class TestIdempotencyEnforce(ServerTestCase):
    """第4ラウンド (3): enforce は書き込みジョブのキー無し投入を拒否する"""
    env_extra = {"QUEUE_WRITE_GUARD": "1", "QUEUE_IDEMPOTENCY": "enforce"}

    def test_enforce_rejects_write_without_key(self):
        code, _ = self.srv.submit("generate", {"prompt": "x"}, side_effect="write")
        self.assertEqual(code, 400)
        # 未申告はガード有効時に write 扱い → 同じく拒否
        code, _ = self.srv.submit("generate", {"prompt": "x"})
        self.assertEqual(code, 400)
        # 読み取りは対象外
        code, _ = self.srv.submit("generate", {"prompt": "x"}, side_effect="read")
        self.assertEqual(code, 201)
        # キー付きの書き込みは通る
        code, _ = self.srv.submit("generate", {"prompt": "x"}, side_effect="write",
                                  idempotency_key="k-1")
        self.assertEqual(code, 201)


class TestIdempotencyEnforceGuardOff(ServerTestCase):
    """第4ラウンド (3): ガード無効時の未申告は write ではないため対象外"""
    env_extra = {"QUEUE_IDEMPOTENCY": "enforce"}

    def test_undeclared_not_write_when_guard_off(self):
        code, _ = self.srv.submit("generate", {"prompt": "x"})
        self.assertEqual(code, 201)
        # 明示 write は対象
        code, _ = self.srv.submit("generate", {"prompt": "x"}, side_effect="write")
        self.assertEqual(code, 400)


class TestFencingLegacyCounter(ServerTestCase):
    """第4ラウンド (3): transition で旧形式 result を受理した件数を数える"""
    env_extra = {"QUEUE_RETRY": "1"}

    def test_legacy_result_counted(self):
        code, body = self.srv.submit("classify", {"text": "t", "labels": ["a"]})
        jid = body["id"]
        self.srv.claim("worker-e")
        code, _ = self.srv.result(jid, "done", {"label": "a"})
        self.assertEqual(code, 200)
        code, body = self.srv.raw("GET", "/metrics")
        self.assertEqual(body["fencing"]["mode"], "transition")
        self.assertEqual(body["fencing"]["legacy_result_count"], 1)

    def test_credentialed_result_not_counted(self):
        code, body = self.srv.submit("classify", {"text": "t", "labels": ["a"]})
        jid = body["id"]
        code, job = self.srv.claim("worker-e")
        code, _ = self.srv.result(jid, "done", {"label": "a"}, worker="worker-e",
                                  lease_id=job["lease_id"])
        self.assertEqual(code, 200)
        code, body = self.srv.raw("GET", "/metrics")
        self.assertEqual(body["fencing"]["legacy_result_count"], 0)


class TestMetricsRound4(ServerTestCase):
    """第4ラウンド (2)(4): 定義の追加と quota スナップショット鮮度の公開"""
    env_extra = {}

    def test_definitions_round4_keys(self):
        code, body = self.srv.raw("GET", "/metrics")
        self.assertEqual(code, 200)
        defs = body["definitions"]
        self.assertIn("hold_compliance_note", defs)
        self.assertIn("hold_alert", defs)
        self.assertIn("3600", defs["hold_alert"])
        self.assertIn("quota_snapshot_freshness", defs)

    def test_quota_snapshot_sections(self):
        path = os.path.join(self.srv.dir, "quota_snapshot.json")
        code, body = self.srv.raw("GET", "/metrics")
        self.assertFalse(body["quota_snapshot"]["present"])
        self.assertFalse(body["quota_snapshot"]["fresh"])
        with open(path, "w", encoding="utf-8") as f:
            json.dump({"updated_at": time.time(),
                       "groq": {"daily_used": 10, "daily_limit": 950}}, f)
        code, body = self.srv.raw("GET", "/metrics")
        self.assertTrue(body["quota_snapshot"]["present"])
        self.assertTrue(body["quota_snapshot"]["fresh"])
        with open(path, "w", encoding="utf-8") as f:
            json.dump({"updated_at": time.time() - 7 * 3600,
                       "groq": {"daily_used": 10, "daily_limit": 950}}, f)
        code, body = self.srv.raw("GET", "/metrics")
        self.assertTrue(body["quota_snapshot"]["present"])
        self.assertFalse(body["quota_snapshot"]["fresh"])
        # 壊れたファイルは欠損扱い
        with open(path, "w", encoding="utf-8") as f:
            f.write("{not json")
        code, body = self.srv.raw("GET", "/metrics")
        self.assertFalse(body["quota_snapshot"]["present"])


# ---------------- 第5ラウンド（Q-20261207-14） ----------------

class TestDeadManualRequeue(ServerTestCase):
    """第5ラウンド (A-5): dead の手動復帰は QUEUE_RETRY（自動再試行）と
    独立に、管理者トークン＋承認記録つきでのみ可能。自動再試行は off のまま"""
    env_extra = {"QUEUE_WRITE_GUARD": "1", "QUEUE_RETRY": "0",
                 "QUEUE_ADMIN_TOKEN": "admin-token"}
    claim_timeout = "1"

    def _dead_job(self):
        # RETRY off では failed は dead にならないため、claim タイムアウトの
        # 上限到達（attempts+1 >= max_attempts）で dead を作る。
        # side_effect="read" を明示するのは、未申告だと WRITE_GUARD の安全側
        # 判定で write 扱いになり、回収時に dead でなく hold へ送られるため
        code, body = self.srv.submit("classify", {"text": "t", "labels": ["a"]},
                                     max_attempts=1, side_effect="read")
        jid = body["id"]
        self.srv.claim("worker-e")
        self.srv.sql("UPDATE jobs SET claimed_at=? WHERE id=?",
                     (time.time() - 10, jid))
        self.srv.claim("worker-e")  # claim ポーリングで recycle_stale が走る
        _, stored = self.srv.get_job(jid)
        assert stored["status"] == "dead", stored["status"]
        return jid

    def test_admin_with_record_200_despite_retry_off(self):
        jid = self._dead_job()
        code, body = self.srv.raw("POST", f"/jobs/{jid}/requeue",
                                  {"actor": "op", "reason": "manual recovery"},
                                  token="admin-token")
        self.assertEqual(code, 200)
        self.assertEqual(body["from_status"], "dead")
        rows = self.srv.sql(
            "SELECT actor, reason, from_status FROM requeue_log WHERE job_id=?",
            (jid,))
        self.assertEqual(rows, [("op", "manual recovery", "dead")])
        _, stored = self.srv.get_job(jid)
        self.assertEqual(stored["status"], "queued")

    def test_worker_token_401(self):
        jid = self._dead_job()
        code, _ = self.srv.raw("POST", f"/jobs/{jid}/requeue",
                               {"actor": "op", "reason": "manual recovery"})
        self.assertEqual(code, 401)
        _, stored = self.srv.get_job(jid)
        self.assertEqual(stored["status"], "dead")

    def test_admin_without_record_400(self):
        jid = self._dead_job()
        for body in ({}, {"actor": "op"}, {"reason": "r"}):
            code, _ = self.srv.raw("POST", f"/jobs/{jid}/requeue", body,
                                   token="admin-token")
            self.assertEqual(code, 400)
        _, stored = self.srv.get_job(jid)
        self.assertEqual(stored["status"], "dead")
        rows = self.srv.sql("SELECT COUNT(*) FROM requeue_log")
        self.assertEqual(rows[0][0], 0)

    def test_auto_retry_stays_off(self):
        # 手動復帰が開いても自動再試行は有効化されない：transient な failed は
        # RETRY off の従来どおり failed のまま（dead にも queued にもならない）
        code, body = self.srv.submit("classify", {"text": "t", "labels": ["a"]})
        jid = body["id"]
        self.srv.claim("worker-e")
        self.srv.result(jid, "failed", {"error": "boom"})
        _, stored = self.srv.get_job(jid)
        self.assertEqual(stored["status"], "failed")


class TestFailedManualRequeue(ServerTestCase):
    """第7ラウンド: failed の手動復帰（本人決定 2026-12-08 04:54）。
    dead の手動復帰（A-5）と同じ形：QUEUE_RETRY とは独立に、管理者
    トークン＋承認記録つきでのみ可能。自動再試行は off のまま"""
    env_extra = {"QUEUE_WRITE_GUARD": "1", "QUEUE_RETRY": "0",
                 "QUEUE_ADMIN_TOKEN": "admin-token"}

    def _failed_job(self):
        code, body = self.srv.submit("classify", {"text": "t", "labels": ["a"]})
        jid = body["id"]
        self.srv.claim("worker-e")
        self.srv.result(jid, "failed", {"error": "boom"})
        _, stored = self.srv.get_job(jid)
        assert stored["status"] == "failed", stored["status"]
        return jid

    def test_admin_with_record_200_despite_retry_off(self):
        jid = self._failed_job()
        code, body = self.srv.raw("POST", f"/jobs/{jid}/requeue",
                                  {"actor": "op", "reason": "manual recovery"},
                                  token="admin-token")
        self.assertEqual(code, 200)
        self.assertEqual(body["from_status"], "failed")
        rows = self.srv.sql(
            "SELECT actor, reason, from_status FROM requeue_log WHERE job_id=?",
            (jid,))
        self.assertEqual(rows, [("op", "manual recovery", "failed")])
        _, stored = self.srv.get_job(jid)
        self.assertEqual(stored["status"], "queued")
        self.assertEqual(stored["attempts"], 0)
        self.assertIsNone(stored["error_class"])
        self.assertIsNone(stored["last_error"])

    def test_requeued_failed_job_completes(self):
        jid = self._failed_job()
        code, _ = self.srv.raw("POST", f"/jobs/{jid}/requeue",
                               {"actor": "op", "reason": "retry after fix"},
                               token="admin-token")
        self.assertEqual(code, 200)
        self.srv.claim("worker-e")
        self.srv.result(jid, "done", {"text": "a"})
        _, stored = self.srv.get_job(jid)
        self.assertEqual(stored["status"], "done")

    def test_worker_token_401(self):
        jid = self._failed_job()
        code, _ = self.srv.raw("POST", f"/jobs/{jid}/requeue",
                               {"actor": "op", "reason": "manual recovery"})
        self.assertEqual(code, 401)
        _, stored = self.srv.get_job(jid)
        self.assertEqual(stored["status"], "failed")

    def test_admin_without_record_400(self):
        jid = self._failed_job()
        for body in ({}, {"actor": "op"}, {"reason": "r"}):
            code, _ = self.srv.raw("POST", f"/jobs/{jid}/requeue", body,
                                   token="admin-token")
            self.assertEqual(code, 400)
        _, stored = self.srv.get_job(jid)
        self.assertEqual(stored["status"], "failed")
        rows = self.srv.sql("SELECT COUNT(*) FROM requeue_log")
        self.assertEqual(rows[0][0], 0)


class TestFailureCauseStats(ServerTestCase):
    """学習ループ 1（第7ラウンド）: /metrics の failure_causes が
    failed／dead を error_class（原因）単位で集計する"""
    env_extra = {"QUEUE_WRITE_GUARD": "1"}

    def _fail(self, error_class):
        code, body = self.srv.submit("classify", {"text": "t", "labels": ["a"]})
        jid = body["id"]
        self.srv.claim("worker-e")
        self.srv.result(jid, "failed", {"error": "boom"})
        self.srv.sql("UPDATE jobs SET error_class=? WHERE id=?", (error_class, jid))
        return jid

    def test_metrics_groups_by_cause(self):
        self._fail("transient")
        self._fail("transient")
        self._fail(None)
        code, body = self.srv.raw("GET", "/metrics")
        self.assertEqual(code, 200)
        fc = body["failure_causes"]["failed_dead"]
        self.assertEqual(fc.get("transient"), 2)
        self.assertEqual(fc.get("unclassified"), 1)
        self.assertIn("hold", body["failure_causes"])


class TestKnowledgeClaims(ServerTestCase):
    """学習ループ 5（第7ラウンド）: claim 台帳。有効期間つきで保持し、
    無効化は削除でなく時刻＋理由の記録で行う。書き込みは管理者系のみ"""
    env_extra = {"QUEUE_KNOWLEDGE": "1", "QUEUE_ADMIN_TOKEN": "admin-token"}
    ADMIN = "admin-token"

    def _create(self, **kw):
        body = {"subject": "worker-e", "claim_key": "result_format",
                "claim_value": "sends worker/lease/generation"}
        body.update(kw)
        return self.srv.raw("POST", "/knowledge/claims", body, token=self.ADMIN)

    def test_create_and_list_active(self):
        code, body = self._create()
        self.assertEqual(code, 201)
        code, body = self.srv.raw("GET", "/knowledge/claims?active=1")
        self.assertEqual(code, 200)
        self.assertEqual(len(body["claims"]), 1)
        self.assertTrue(body["claims"][0]["active"])
        self.assertEqual(body["claims"][0]["subject"], "worker-e")

    def test_create_requires_admin(self):
        code, _ = self.srv.raw("POST", "/knowledge/claims",
                               {"subject": "x", "claim_key": "k", "claim_value": "v"})
        self.assertEqual(code, 401)

    def test_create_validation_400(self):
        for body in ({"claim_key": "k", "claim_value": "v"},
                     {"subject": "x", "claim_value": "v"},
                     {"subject": "x", "claim_key": "k"}):
            code, _ = self.srv.raw("POST", "/knowledge/claims", body, token=self.ADMIN)
            self.assertEqual(code, 400)

    def test_invalidate_records_and_never_deletes(self):
        _, body = self._create()
        cid = body["id"]
        code, _ = self.srv.raw("POST", f"/knowledge/claims/{cid}/invalidate", {},
                               token=self.ADMIN)
        self.assertEqual(code, 400)
        code, _ = self.srv.raw("POST", f"/knowledge/claims/{cid}/invalidate",
                               {"reason": "superseded by re-measurement"}, token=self.ADMIN)
        self.assertEqual(code, 200)
        code, _ = self.srv.raw("POST", f"/knowledge/claims/{cid}/invalidate",
                               {"reason": "again"}, token=self.ADMIN)
        self.assertEqual(code, 409)
        code, body = self.srv.raw("GET", "/knowledge/claims?active=1")
        self.assertEqual(body["claims"], [])
        code, body = self.srv.raw("GET", "/knowledge/claims")
        self.assertEqual(len(body["claims"]), 1)
        row = body["claims"][0]
        self.assertIsNotNone(row["invalidated_at"])
        self.assertEqual(row["invalidate_reason"], "superseded by re-measurement")
        self.assertFalse(row["active"])

    def test_expired_claim_is_not_active(self):
        import time as _t
        code, _ = self._create(valid_until=_t.time() - 10)
        self.assertEqual(code, 201)
        code, body = self.srv.raw("GET", "/knowledge/claims?active=1")
        self.assertEqual(body["claims"], [])
        code, body = self.srv.raw("GET", "/knowledge/claims")
        self.assertEqual(len(body["claims"]), 1)
        self.assertFalse(body["claims"][0]["active"])


class TestKnowledgeDisabled(ServerTestCase):
    """QUEUE_KNOWLEDGE off では claim 台帳の入口自体が無い"""
    env_extra = {"QUEUE_ADMIN_TOKEN": "admin-token"}

    def test_endpoints_404_when_off(self):
        code, _ = self.srv.raw("GET", "/knowledge/claims")
        self.assertEqual(code, 404)
        code, _ = self.srv.raw("POST", "/knowledge/claims",
                               {"subject": "x", "claim_key": "k", "claim_value": "v"},
                               token="admin-token")
        self.assertEqual(code, 404)


class TestLearningProposals(ServerTestCase):
    """学習ループ 2（第7ラウンド）: 繰り返しパターンからの改善案の
    自動起案。draft のみで自動有効化はしない。pattern_key で重複防止"""
    env_extra = {"QUEUE_KNOWLEDGE": "1", "QUEUE_LEARNING": "1",
                 "QUEUE_LEARNING_CAUSE_THRESHOLD": "3",
                 "QUEUE_ADMIN_TOKEN": "admin-token"}
    ADMIN = "admin-token"

    def _fail(self, n, error_class="transient"):
        for _ in range(n):
            code, body = self.srv.submit("classify", {"text": "t", "labels": ["a"]})
            jid = body["id"]
            self.srv.claim("worker-e")
            self.srv.result(jid, "failed", {"error": "boom"})
            self.srv.sql("UPDATE jobs SET error_class=? WHERE id=?", (error_class, jid))

    def _proposals(self):
        code, body = self.srv.raw("GET", "/learning/proposals")
        self.assertEqual(code, 200)
        return body["proposals"]

    def test_failure_cause_draft_and_dedupe(self):
        self._fail(3)
        code, body = self.srv.raw("POST", "/learning/draft", {}, token=self.ADMIN)
        self.assertEqual(code, 200)
        props = [p for p in self._proposals() if p["pattern_key"] == "failure_cause:transient"]
        self.assertEqual(len(props), 1)
        self.assertEqual(props[0]["status"], "draft")
        self.assertEqual(props[0]["evidence"]["count"], 3)
        code, body = self.srv.raw("POST", "/learning/draft", {}, token=self.ADMIN)
        self.assertEqual(body["drafted"], [])
        props = [p for p in self._proposals() if p["pattern_key"] == "failure_cause:transient"]
        self.assertEqual(len(props), 1)

    def test_draft_requires_admin(self):
        code, _ = self.srv.raw("POST", "/learning/draft", {})
        self.assertEqual(code, 401)

    def test_expired_claim_drafts_remeasurement(self):
        import time as _t
        code, body = self.srv.raw(
            "POST", "/knowledge/claims",
            {"subject": "worker-a", "claim_key": "speed",
             "claim_value": "80 tok/s", "valid_until": _t.time() - 10},
            token=self.ADMIN)
        self.assertEqual(code, 201)
        self.srv.raw("POST", "/learning/draft", {}, token=self.ADMIN)
        props = [p for p in self._proposals() if p["pattern_key"].startswith("claim_expired:")]
        self.assertEqual(len(props), 1)
        self.assertEqual(props[0]["status"], "draft")


class TestLearningDisabled(ServerTestCase):
    """QUEUE_LEARNING off では起案の入口自体が無い"""
    env_extra = {"QUEUE_ADMIN_TOKEN": "admin-token"}

    def test_endpoints_404_when_off(self):
        code, _ = self.srv.raw("GET", "/learning/proposals")
        self.assertEqual(code, 404)
        code, _ = self.srv.raw("POST", "/learning/draft", {}, token="admin-token")
        self.assertEqual(code, 404)


class TestMetricsCounterSince(ServerTestCase):
    """第5ラウンド (A-2): enforce 判定を「24時間の増分」で行えるよう、
    /metrics のカウンタに観測開始時刻（since）を含める"""
    env_extra = {"QUEUE_WRITE_GUARD": "1", "QUEUE_IDEMPOTENCY": "warn"}

    def test_counters_have_since(self):
        code, body = self.srv.raw("GET", "/metrics")
        self.assertEqual(code, 200)
        for section in ("fencing", "idempotency"):
            self.assertIn("since", body[section])
            self.assertGreater(body[section]["since"], 0)
            self.assertLessEqual(body[section]["since"], body["generated_at"])

    def test_enforce_criterion_defined(self):
        code, body = self.srv.raw("GET", "/metrics")
        defs = body["definitions"]
        self.assertIn("enforce_criterion", defs)
        self.assertIn("24", defs["enforce_criterion"])
        # A-1: hold アラート定義に24時間ごとの再通知が含まれる
        self.assertIn("86400", defs["hold_alert"])


# ---------------- 参加キット（磨きラウンド）: env ワーカー登録と echo ----------------

class TestEnvWorkerRegistration(ServerTestCase):
    """QUEUE_WORKERS でコード編集なしにワーカーを登録できること（全フラグ off）"""
    env_extra = {"QUEUE_WORKERS": "demo-worker=echo,classify"}

    def test_env_worker_claims_echo_and_completes(self):
        code, body = self.srv.submit("echo", {"text": "hello"})
        self.assertEqual(code, 201)
        jid = body["id"]
        code, job = self.srv.claim("demo-worker")
        self.assertEqual(code, 200)
        self.assertEqual(job["id"], jid)
        self.assertEqual(job["kind"], "echo")
        code, _ = self.srv.result(
            jid, "done", {"echo": "hello"}, worker=job["worker"],
            lease_id=job["lease_id"], generation=job["generation"])
        self.assertEqual(code, 200)
        _, stored = self.srv.get_job(jid)
        self.assertEqual(stored["status"], "done")

    def test_env_worker_kinds_restricted(self):
        self.srv.submit("generate", {"prompt": "x"})
        code, _ = self.srv.claim("demo-worker")
        self.assertEqual(code, 204)

    def test_unregistered_worker_still_403(self):
        code, _ = self.srv.claim("no-such-worker")
        self.assertEqual(code, 403)


class TestEnvWorkerRegistrationRoutes(ServerTestCase):
    """full-ROUTES でも env 登録ワーカーが claim できること
    （KIND_ORDER 末尾への追加が効く）"""
    env_extra = {"QUEUE_ROUTES": "1", "QUEUE_WORKERS": "demo-worker=echo"}

    def test_env_worker_claims_under_full_routes(self):
        code, body = self.srv.submit("echo", {"text": "hi"})
        self.assertEqual(code, 201)
        code, job = self.srv.claim("demo-worker")
        self.assertEqual(code, 200)
        self.assertEqual(job["id"], body["id"])


class TestEnvWorkerRegistrationPartialRoutes(ServerTestCase):
    """段階導入（ROUTES_KINDS 指定）でも env 登録ワーカーが
    非対象 kind を従来経路で claim できること"""
    env_extra = {"QUEUE_ROUTES": "1", "QUEUE_ROUTES_KINDS": "classify,summary",
                 "QUEUE_WORKERS": "demo-worker=echo"}

    def test_env_worker_claims_under_partial_routes(self):
        code, body = self.srv.submit("echo", {"text": "hi"})
        self.assertEqual(code, 201)
        code, job = self.srv.claim("demo-worker")
        self.assertEqual(code, 200)
        self.assertEqual(job["id"], body["id"])


class TestEchoValidation(ServerTestCase):
    """echo の payload 契約（QUEUE_VALIDATION=enforce）"""
    env_extra = {"QUEUE_VALIDATION": "enforce"}

    def test_echo_valid_201(self):
        code, _ = self.srv.submit("echo", {"text": "hello"})
        self.assertEqual(code, 201)

    def test_echo_missing_text_400(self):
        code, _ = self.srv.submit("echo", {})
        self.assertEqual(code, 400)

    def test_echo_empty_text_400(self):
        code, _ = self.srv.submit("echo", {"text": ""})
        self.assertEqual(code, 400)


# ---------------- 第7ラウンド 項目2: ドメインキー正規化＋書き込みレーン直列化 ----------------

class TestNormalizeDomain(unittest.TestCase):
    """項目2: normalize_domain の単体テスト（表記ゆれの同一視と、
    正規化できない宛先の None 判定）"""

    def test_url_forms_unify(self):
        mod = _load_server_module()
        expected = "github.com/dgtlchika/tsunagu"
        for raw in ("https://github.com/DgtlChika/Tsunagu",
                    "http://github.com/dgtlchika/tsunagu/",
                    "git@github.com:dgtlchika/tsunagu.git",
                    "github.com/dgtlchika/tsunagu",
                    "https://www.github.com/dgtlchika/tsunagu"):
            self.assertEqual(mod.normalize_domain(raw), expected, raw)

    def test_account_forms(self):
        mod = _load_server_module()
        self.assertEqual(mod.normalize_domain("@Dgtl_Chika"), "dgtl_chika")
        self.assertEqual(mod.normalize_domain("x.com/@Dgtl_Chika"), "x.com/dgtl_chika")
        self.assertEqual(mod.normalize_domain("dgtlchika.hatenablog.com"),
                         "dgtlchika.hatenablog.com")

    def test_unnormalizable_returns_none(self):
        mod = _load_server_module()
        for raw in ("", "   ", None, 123, "has space.example", "日本語ドメイン"):
            self.assertIsNone(mod.normalize_domain(raw), raw)


class TestWriteLaneEnforce(ServerTestCase):
    """項目2（QUEUE_WRITE_LANE=enforce）: 同一ドメインの書き込みは同時に
    claimed 1件まで。別ドメインは並列可。読み取りは対象外。正規化
    できない宛先の書き込みはレーンに入れない"""
    env_extra = {"QUEUE_WRITE_LANE": "enforce"}

    def _write(self, domain, **kw):
        top = {"side_effect": "write"}
        if domain is not None:
            top["domain"] = domain
        top.update(kw)
        code, body = self.srv.submit("generate", {"prompt": "x"}, **top)
        self.assertEqual(code, 201)
        return body["id"]

    def test_same_domain_serialized_across_spellings(self):
        j1 = self._write("https://github.com/DgtlChika/Tsunagu")
        j2 = self._write("git@github.com:dgtlchika/tsunagu.git")
        code, body = self.srv.claim("worker-a")
        self.assertEqual((code, body["id"]), (200, j1))
        # 同一ドメイン（表記が違っても同一キー）が占有中は claim できない
        code, _ = self.srv.claim("worker-a")
        self.assertEqual(code, 204)
        # 完了すれば次の書き込みが入れる
        code, _ = self.srv.result(j1, "done", worker="worker-a",
                                   lease_id=body["lease_id"], generation=body["generation"])
        self.assertEqual(code, 200)
        code, body = self.srv.claim("worker-a")
        self.assertEqual((code, body["id"]), (200, j2))

    def test_different_domains_parallel(self):
        j1 = self._write("github.com/a/one")
        j2 = self._write("example.com/blog")
        code, body = self.srv.claim("worker-a")
        self.assertEqual(body["id"], j1)
        code, body = self.srv.claim("worker-a")
        self.assertEqual((code, body["id"]), (200, j2))

    def test_undomained_write_not_claimable(self):
        j1 = self._write(None)
        j2 = self._write("example.com/blog")
        # 宛先なしの書き込みはレーンに入れず、後続の宛先つきが先に取れる
        code, body = self.srv.claim("worker-a")
        self.assertEqual((code, body["id"]), (200, j2))
        code, _ = self.srv.claim("worker-a")
        self.assertEqual(code, 204)
        code, job = self.srv.get_job(j1)
        self.assertEqual(job["status"], "queued")

    def test_read_jobs_unaffected(self):
        j1 = self._write("example.com/blog")
        code, body = self.srv.claim("worker-a")
        self.assertEqual(body["id"], j1)
        code, r = self.srv.submit("generate", {"prompt": "y"},
                                  side_effect="read", domain="example.com/blog")
        self.assertEqual(code, 201)
        code, body = self.srv.claim("worker-a")
        self.assertEqual((code, body["id"]), (200, r["id"]))

    def test_domain_stored_normalized(self):
        j1 = self._write("https://github.com/DgtlChika/Tsunagu")
        code, job = self.srv.get_job(j1)
        self.assertEqual(job["domain"], "https://github.com/DgtlChika/Tsunagu")
        self.assertEqual(job["domain_key"], "github.com/dgtlchika/tsunagu")


class TestWriteLaneWarn(ServerTestCase):
    """項目2（warn）: 競合しても claim は止めず、件数を /metrics で数える"""
    env_extra = {"QUEUE_WRITE_LANE": "warn"}

    def test_conflict_counted_but_claim_proceeds(self):
        for d in ("example.com/blog", "example.com/blog"):
            code, _ = self.srv.submit("generate", {"prompt": "x"},
                                      side_effect="write", domain=d)
            self.assertEqual(code, 201)
        code, _ = self.srv.claim("worker-a")
        self.assertEqual(code, 200)
        code, _ = self.srv.claim("worker-a")
        self.assertEqual(code, 200)
        code, m = self.srv.raw("GET", "/metrics")
        self.assertEqual(m["write_lane"]["mode"], "warn")
        self.assertEqual(m["write_lane"]["conflicts_warn_count"], 1)
        self.assertEqual(m["write_lane"]["occupied_domains"], 1)


class TestWriteLaneOff(ServerTestCase):
    """項目2（off＝既定）: レーン制御なし（従来挙動の回帰）"""
    env_extra = {}

    def test_parallel_claims_allowed_when_off(self):
        for _ in range(2):
            code, _ = self.srv.submit("generate", {"prompt": "x"},
                                      side_effect="write", domain="example.com/blog")
            self.assertEqual(code, 201)
        code, _ = self.srv.claim("worker-a")
        self.assertEqual(code, 200)
        code, _ = self.srv.claim("worker-a")
        self.assertEqual(code, 200)
        code, m = self.srv.raw("GET", "/metrics")
        self.assertEqual(m["write_lane"]["mode"], "off")
        self.assertEqual(m["write_lane"]["conflicts_warn_count"], 0)


class TestDomainValidation(ServerTestCase):
    """項目2／4: domain と requires_approval のトップレベル検証"""
    env_extra = {"QUEUE_VALIDATION": "enforce"}

    def test_domain_must_be_string(self):
        code, _ = self.srv.submit("generate", {"prompt": "x"}, domain=123)
        self.assertEqual(code, 400)

    def test_requires_approval_must_be_bool(self):
        code, _ = self.srv.submit("generate", {"prompt": "x"}, requires_approval="yes")
        self.assertEqual(code, 400)

    def test_valid_forms_accepted(self):
        code, _ = self.srv.submit("generate", {"prompt": "x"},
                                  domain="example.com/blog", requires_approval=True)
        self.assertEqual(code, 201)


# ---------------- 第7ラウンド 項目4: D3 本体（承認の結びつけ）＋D4 ----------------

class TestApprovalEnforce(ServerTestCase):
    """項目4（QUEUE_APPROVAL=enforce）: 承認はジョブID＋宛先＋内容
    ハッシュ＋有効期限に結びつく。有効な承認が無い承認必須ジョブは
    claim できない。承認は実行ワーカーには結びつかない"""
    env_extra = {"QUEUE_APPROVAL": "enforce", "QUEUE_ADMIN_TOKEN": "admin-token"}
    ADMIN = "admin-token"

    def _submit_ra(self, **kw):
        top = {"requires_approval": True}
        top.update(kw)
        code, body = self.srv.submit("generate", {"prompt": "x"}, **top)
        self.assertEqual(code, 201)
        return body["id"]

    def _approve(self, job_id, token=None, **kw):
        body = {"actor": "owner", "reason": "確認済み"}
        body.update(kw)
        return self.srv.raw("POST", f"/jobs/{job_id}/approve", body,
                            token=token or self.ADMIN)

    def test_claim_blocked_until_approved(self):
        jid = self._submit_ra()
        code, _ = self.srv.claim("worker-a")
        self.assertEqual(code, 204)
        code, body = self._approve(jid)
        self.assertEqual(code, 201)
        self.assertIn("content_hash", body)
        code, body = self.srv.claim("worker-a")
        self.assertEqual((code, body["id"]), (200, jid))

    def test_approve_requires_admin_and_record(self):
        jid = self._submit_ra()
        code, _ = self.srv.raw("POST", f"/jobs/{jid}/approve",
                               {"actor": "owner", "reason": "ok"})
        self.assertEqual(code, 401)  # 作業用トークンでは承認できない
        code, _ = self._approve(jid, reason="")
        self.assertEqual(code, 400)  # 理由なしは記録として不完全
        code, _ = self._approve(999999)
        self.assertEqual(code, 404)

    def test_expired_approval_does_not_unlock(self):
        jid = self._submit_ra()
        code, _ = self._approve(jid)
        self.assertEqual(code, 201)
        self.srv.sql("UPDATE approvals SET expires_at = ? WHERE job_id = ?",
                     (time.time() - 1, jid))
        code, _ = self.srv.claim("worker-a")
        self.assertEqual(code, 204)
        code, body = self.srv.raw("GET", f"/approvals?job_id={jid}")
        self.assertFalse(body["approvals"][0]["valid"])

    def test_revoked_approval_does_not_unlock(self):
        jid = self._submit_ra()
        _, abody = self._approve(jid)
        code, _ = self.srv.raw("POST", f"/approvals/{abody['id']}/revoke",
                               {"actor": "owner", "reason": "取りやめ"},
                               token=self.ADMIN)
        self.assertEqual(code, 200)
        code, _ = self.srv.claim("worker-a")
        self.assertEqual(code, 204)
        # 取り消しは削除でなく記録として残る
        code, body = self.srv.raw("GET", f"/approvals?job_id={jid}")
        self.assertEqual(len(body["approvals"]), 1)
        self.assertEqual(body["approvals"][0]["status"], "revoked")
        self.assertEqual(body["approvals"][0]["revoked_by"], "owner")

    def test_content_change_blocks_approval(self):
        jid = self._submit_ra()
        # 投入後に内容が変わっていたら、その内容では承認できない（409）
        self.srv.sql("UPDATE jobs SET payload = ? WHERE id = ?",
                     (json.dumps({"prompt": "tampered"}), jid))
        code, _ = self._approve(jid)
        self.assertEqual(code, 409)

    def test_unflagged_jobs_claim_normally(self):
        code, body = self.srv.submit("generate", {"prompt": "x"})
        self.assertEqual(code, 201)
        code, claimed = self.srv.claim("worker-a")
        self.assertEqual((code, claimed["id"]), (200, body["id"]))

    def test_metrics_awaiting(self):
        self._submit_ra()
        code, m = self.srv.raw("GET", "/metrics")
        self.assertEqual(m["approvals"]["mode"], "enforce")
        self.assertEqual(m["approvals"]["awaiting"], 1)
        self.assertEqual(m["approvals"]["active"], 0)


class TestApprovalD4Lane(ServerTestCase):
    """項目4＋D-20261207-4: 承認待ちの書き込みジョブは書き込みレーンを
    占有しない。承認が確定してからレーンの順番に入る（二段階構成）"""
    env_extra = {"QUEUE_APPROVAL": "enforce", "QUEUE_WRITE_LANE": "enforce",
                 "QUEUE_ADMIN_TOKEN": "admin-token"}

    def test_waiting_job_does_not_block_lane(self):
        code, a = self.srv.submit("generate", {"prompt": "a"}, side_effect="write",
                                  domain="example.com/blog", requires_approval=True)
        self.assertEqual(code, 201)
        code, b = self.srv.submit("generate", {"prompt": "b"}, side_effect="write",
                                  domain="example.com/blog")
        self.assertEqual(code, 201)
        # A は承認待ちで claim できず、B が先にレーンへ入れる
        code, body = self.srv.claim("worker-a")
        self.assertEqual((code, body["id"]), (200, b["id"]))
        # B の実行中に A を承認しても、レーン占有は B の完了待ち
        code, _ = self.srv.raw("POST", f"/jobs/{a['id']}/approve",
                               {"actor": "owner", "reason": "確認済み"},
                               token="admin-token")
        self.assertEqual(code, 201)
        code, _ = self.srv.claim("worker-a")
        self.assertEqual(code, 204)
        code, _ = self.srv.result(b["id"], "done", worker="worker-a",
                                  lease_id=body["lease_id"],
                                  generation=body["generation"])
        self.assertEqual(code, 200)
        code, body = self.srv.claim("worker-a")
        self.assertEqual((code, body["id"]), (200, a["id"]))


class TestApprovalWarn(ServerTestCase):
    """項目4（warn）: 承認が無くても claim は止めず、欠落を数える"""
    env_extra = {"QUEUE_APPROVAL": "warn", "QUEUE_ADMIN_TOKEN": "admin-token"}

    def test_missing_approval_counted_but_claim_proceeds(self):
        code, j1 = self.srv.submit("generate", {"prompt": "x"}, requires_approval=True)
        self.assertEqual(code, 201)
        code, _ = self.srv.claim("worker-a")
        self.assertEqual(code, 200)
        code, m = self.srv.raw("GET", "/metrics")
        self.assertEqual(m["approvals"]["missing_warn_count"], 1)
        # 承認がある場合は数えない
        code, j2 = self.srv.submit("generate", {"prompt": "y"}, requires_approval=True)
        self.assertEqual(code, 201)
        code, _ = self.srv.raw("POST", f"/jobs/{j2['id']}/approve",
                               {"actor": "owner", "reason": "確認済み"},
                               token="admin-token")
        self.assertEqual(code, 201)
        code, _ = self.srv.claim("worker-a")
        self.assertEqual(code, 200)
        code, m = self.srv.raw("GET", "/metrics")
        self.assertEqual(m["approvals"]["missing_warn_count"], 1)


class TestApprovalDisabled(ServerTestCase):
    """項目4（off＝既定）: 承認系エンドポイント自体が無い"""
    env_extra = {"QUEUE_ADMIN_TOKEN": "admin-token"}

    def test_endpoints_404_when_off(self):
        code, _ = self.srv.raw("POST", "/jobs/1/approve",
                               {"actor": "owner", "reason": "ok"}, token="admin-token")
        self.assertEqual(code, 404)
        code, _ = self.srv.raw("GET", "/approvals")
        self.assertEqual(code, 404)


class TestContentHash(unittest.TestCase):
    """項目4: 内容ハッシュは内容と宛先に結びつき、決定的であること"""

    def test_hash_binds_content_and_destination(self):
        mod = _load_server_module()
        h1 = mod.job_content_hash("generate", {"prompt": "x"}, "example.com/blog")
        h2 = mod.job_content_hash("generate", {"prompt": "x"}, "example.com/blog")
        h3 = mod.job_content_hash("generate", {"prompt": "y"}, "example.com/blog")
        h4 = mod.job_content_hash("generate", {"prompt": "x"}, "example.com/other")
        self.assertEqual(h1, h2)
        self.assertNotEqual(h1, h3)
        self.assertNotEqual(h1, h4)


class TestHumaneyesShadow(ServerTestCase):
    """人の目シャドー（2026-12-13）: 事前タグと成果指標をサイドカーへ
    記録だけする。割り振り・claim の挙動は変えない"""
    env_extra = {"QUEUE_HUMANEYES": "1"}

    FULL_TAGS = {"task_mode": "implement", "blast_radius": "multi",
                 "input_volume": "large", "has_oracle": True,
                 "unmeasurable_gate": False}

    def setUp(self):
        super().setUp()
        # サイドカーもテスト間で持ち越さない
        if os.path.exists(self.srv.sidecar_path):
            conn = sqlite3.connect(self.srv.sidecar_path)
            try:
                conn.execute("DELETE FROM job_tags")
                conn.execute("DELETE FROM job_outcomes")
                conn.commit()
            except sqlite3.OperationalError:
                pass  # テーブル未作成（まだ何も記録していない）
            finally:
                conn.close()

    def _claimed_job(self, **submit_top):
        code, body = self.srv.submit("generate", {"prompt": "x"}, **submit_top)
        self.assertEqual(code, 201)
        jid = body["id"]
        code, job = self.srv.claim("worker-b")
        self.assertEqual(code, 200)
        self.assertEqual(job["id"], jid)
        return jid

    def test_tags_saved_and_visible_via_shadow(self):
        code, body = self.srv.submit("generate", {"prompt": "x"}, pre_tags=self.FULL_TAGS)
        self.assertEqual(code, 201)
        code, shadow = self.srv.raw("GET", f"/jobs/{body['id']}/shadow")
        self.assertEqual(code, 200)
        self.assertEqual(shadow["tags"]["task_mode"], "implement")
        self.assertEqual(shadow["tags"]["blast_radius"], "multi")
        self.assertEqual(shadow["tags"]["input_volume"], "large")
        self.assertIs(shadow["tags"]["has_oracle"], True)
        self.assertIs(shadow["tags"]["unmeasurable_gate"], False)
        self.assertEqual(shadow["outcomes"], [])

    def test_partial_tags_leave_rest_null(self):
        code, body = self.srv.submit("generate", {"prompt": "x"},
                                     pre_tags={"task_mode": "research"})
        self.assertEqual(code, 201)
        _, shadow = self.srv.raw("GET", f"/jobs/{body['id']}/shadow")
        self.assertEqual(shadow["tags"]["task_mode"], "research")
        self.assertIsNone(shadow["tags"]["blast_radius"])
        self.assertIsNone(shadow["tags"]["has_oracle"])

    def test_no_tags_shadow_is_empty(self):
        code, body = self.srv.submit("generate", {"prompt": "x"})
        self.assertEqual(code, 201)
        code, shadow = self.srv.raw("GET", f"/jobs/{body['id']}/shadow")
        self.assertEqual(code, 200)
        self.assertIsNone(shadow["tags"])
        self.assertEqual(shadow["outcomes"], [])

    def test_invalid_pre_tags_rejected(self):
        for bad in ({"task_mode": "bogus"},
                    {"blast_radius": "wide"},
                    {"input_volume": 3},
                    {"has_oracle": "yes"},
                    {"unknown_key": True}):
            code, _ = self.srv.submit("generate", {"prompt": "x"}, pre_tags=bad)
            self.assertEqual(code, 400, bad)
        code, _ = self.srv.submit("generate", {"prompt": "x"}, pre_tags="implement")
        self.assertEqual(code, 400)

    def test_idempotent_resubmit_keeps_first_tags(self):
        code, body = self.srv.submit("generate", {"prompt": "x"},
                                     idempotency_key="he-key-1",
                                     pre_tags={"task_mode": "implement"})
        self.assertEqual(code, 201)
        code, body2 = self.srv.submit("generate", {"prompt": "x"},
                                      idempotency_key="he-key-1",
                                      pre_tags={"task_mode": "writing"})
        self.assertEqual(code, 200)
        self.assertTrue(body2["deduplicated"])
        _, shadow = self.srv.raw("GET", f"/jobs/{body['id']}/shadow")
        self.assertEqual(shadow["tags"]["task_mode"], "implement")

    def test_outcome_via_result(self):
        jid = self._claimed_job()
        code, _ = self.srv.result(jid, "done", {"out": 1},
                                  outcome={"first_pass": True, "rework": False})
        self.assertEqual(code, 200)
        _, shadow = self.srv.raw("GET", f"/jobs/{jid}/shadow")
        self.assertEqual(len(shadow["outcomes"]), 1)
        self.assertIs(shadow["outcomes"][0]["first_pass"], True)
        self.assertIs(shadow["outcomes"][0]["rework"], False)
        self.assertEqual(shadow["outcomes"][0]["source"], "result")

    def test_outcome_not_recorded_on_failed(self):
        jid = self._claimed_job()
        code, _ = self.srv.result(jid, "failed", {"error": "boom"},
                                  outcome={"first_pass": False, "rework": True})
        self.assertEqual(code, 200)
        _, shadow = self.srv.raw("GET", f"/jobs/{jid}/shadow")
        self.assertEqual(shadow["outcomes"], [])

    def test_invalid_outcome_rejected_before_state_change(self):
        jid = self._claimed_job()
        code, _ = self.srv.result(jid, "done", {"out": 1}, outcome={"first_pass": "yes"})
        self.assertEqual(code, 400)
        _, job = self.srv.get_job(jid)
        self.assertEqual(job["status"], "claimed")

    def test_outcome_via_endpoint(self):
        jid = self._claimed_job()
        code, _ = self.srv.result(jid, "done", {"out": 1})
        self.assertEqual(code, 200)
        code, _ = self.srv.raw("POST", f"/jobs/{jid}/outcome",
                               {"first_pass": False, "rework": True, "source": "verifier-x"})
        self.assertEqual(code, 201)
        _, shadow = self.srv.raw("GET", f"/jobs/{jid}/shadow")
        self.assertEqual(len(shadow["outcomes"]), 1)
        self.assertIs(shadow["outcomes"][0]["first_pass"], False)
        self.assertIs(shadow["outcomes"][0]["rework"], True)
        self.assertEqual(shadow["outcomes"][0]["source"], "verifier-x")

    def test_outcome_endpoint_requires_a_metric(self):
        jid = self._claimed_job()
        code, _ = self.srv.raw("POST", f"/jobs/{jid}/outcome", {"source": "verifier-x"})
        self.assertEqual(code, 400)

    def test_unknown_job_404(self):
        code, _ = self.srv.raw("GET", "/jobs/999999/shadow")
        self.assertEqual(code, 404)
        code, _ = self.srv.raw("POST", "/jobs/999999/outcome", {"first_pass": True})
        self.assertEqual(code, 404)

    def test_unmeasurable_gate_is_record_only(self):
        # 記録のみ: claim の可否・対象は従来と変わらない
        code, body = self.srv.submit("generate", {"prompt": "x"},
                                     pre_tags={"unmeasurable_gate": True})
        self.assertEqual(code, 201)
        code, job = self.srv.claim("worker-b")
        self.assertEqual(code, 200)
        self.assertEqual(job["id"], body["id"])


class TestHumaneyesOff(ServerTestCase):
    """人の目シャドー: フラグ off では専用エンドポイントは 404、
    pre_tags は無視し、サイドカーは作らない（従来と完全同一挙動）"""
    env_extra = {}

    def test_endpoints_404_when_off(self):
        code, body = self.srv.submit("generate", {"prompt": "x"})
        self.assertEqual(code, 201)
        code, _ = self.srv.raw("GET", f"/jobs/{body['id']}/shadow")
        self.assertEqual(code, 404)
        code, _ = self.srv.raw("POST", f"/jobs/{body['id']}/outcome", {"first_pass": True})
        self.assertEqual(code, 404)

    def test_pre_tags_ignored_when_off(self):
        # 形式不正なタグでも off では検証せず受理する（従来挙動）
        code, body = self.srv.submit("generate", {"prompt": "x"},
                                     pre_tags={"task_mode": "bogus"})
        self.assertEqual(code, 201)
        self.assertFalse(os.path.exists(self.srv.sidecar_path))


if __name__ == "__main__":
    unittest.main()
