#!/usr/bin/env python3
"""tsunagu ワーカーテンプレート（参加キット）＋ 承認ゲート デモ用 publish ハンドラ

1プロセス立てるだけで、手持ちの端末を tsunagu キューのワーカーとして
参加させるための最小テンプレートです。標準ライブラリのみで動きます。

使い方:
  1. worker.env.example を worker.env にコピーして、サーバー URL・
     トークン・ワーカー名を自分の環境の値に書き換える
  2. python3 worker_template.py

設定はすべて環境変数（または同ディレクトリの worker.env）から読みます。
コード内に環境固有の値（IP・トークン・ワーカー名）は書きません。

  TSUNAGU_SERVER_URL    キューサーバーの URL（既定 http://127.0.0.1:8790）
  TSUNAGU_TOKEN         作業用トークン（サーバーの QUEUE_TOKEN と同じ値）
  TSUNAGU_WORKER_NAME   ワーカー名（サーバー側の登録名と一致させる）
  TSUNAGU_POLL_SEC      ジョブが無いときのポーリング間隔秒（既定 5）
  TSUNAGU_HEARTBEAT_SEC 処理中のハートビート間隔秒（既定 60。0 で無効）
  TSUNAGU_ENV_FILE      worker.env のパス（既定はこのファイルの隣）

kind の追加方法:
  HANDLERS へ「kind 名 → payload を受け取り result（JSON 化できる値）を
  返す関数」を登録するだけです。下の echo が最小例で、その下に既存 kind
  （summary）へ接続する例をコメントで置いてあります。サーバー側では、
  扱う kind をワーカー登録（QUEUE_WORKERS 等）に含めてください。
"""
import json
import os
import signal
import sys
import threading
import time
import urllib.error
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))


def _load_env_file():
    """worker.env（KEY=VALUE）を環境変数へ読み込む。実環境変数が優先。"""
    path = os.environ.get("TSUNAGU_ENV_FILE") or os.path.join(HERE, "worker.env")
    try:
        with open(path, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                key, value = line.split("=", 1)
                os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))
    except OSError:
        pass


_load_env_file()

SERVER_URL = os.environ.get("TSUNAGU_SERVER_URL", "http://127.0.0.1:8790").rstrip("/")
TOKEN = os.environ.get("TSUNAGU_TOKEN", "")
WORKER_NAME = os.environ.get("TSUNAGU_WORKER_NAME", "")
POLL_SEC = float(os.environ.get("TSUNAGU_POLL_SEC", "5"))
HEARTBEAT_SEC = float(os.environ.get("TSUNAGU_HEARTBEAT_SEC", "60"))

_shutdown = threading.Event()


def log(msg):
    print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] {msg}", flush=True)


# ---------------- キューへの HTTP ----------------

def queue_http(method, path, body=None, timeout=30):
    req = urllib.request.Request(SERVER_URL + path, method=method)
    if TOKEN:
        req.add_header("Authorization", f"Bearer {TOKEN}")
    data = None
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode()
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, data=data, timeout=timeout) as res:
            text = res.read().decode()
            return res.status, (json.loads(text) if text else None)
    except urllib.error.HTTPError as e:
        text = e.read().decode()
        try:
            return e.code, (json.loads(text) if text else None)
        except json.JSONDecodeError:
            return e.code, None


def claim():
    return queue_http("GET", f"/jobs/next?worker={WORKER_NAME}")


def post_result(job, status, result):
    """result 報告。claim 応答の lease_id／generation を付けて送る
    （フェンシング照合用。サーバー側では任意項目として扱われる）。"""
    body = {"status": status, "result": result, "worker": WORKER_NAME}
    if job.get("lease_id"):
        body["lease_id"] = job["lease_id"]
    if isinstance(job.get("generation"), int):
        body["generation"] = job["generation"]
    return queue_http("POST", f"/jobs/{job['id']}/result", body)


def heartbeat(job, state="working"):
    body = {"worker": WORKER_NAME, "state": state}
    if job.get("lease_id"):
        body["lease_id"] = job["lease_id"]
    return queue_http("POST", f"/jobs/{job['id']}/heartbeat", body)


# ---------------- kind ハンドラ ----------------

HANDLERS = {}


def handler(kind):
    def deco(fn):
        HANDLERS[kind] = fn
        return fn
    return deco


@handler("echo")
def handle_echo(payload):
    """サンプル kind: 受け取った text をそのまま返す（参加確認用）。"""
    return {"echo": payload.get("text", "")}


# 既存 kind への接続例（必要なものだけコメントを外して使う）:
#
# @handler("summary")
# def handle_summary(payload):
#     # 例: ローカルの要約コマンドや LLM CLI に payload["text"] を渡す。
#     # ここでは外部コマンドを呼ぶ形だけを示す（実装は環境に合わせて差し替える）。
#     import subprocess
#     proc = subprocess.run(
#         ["your-summarizer", "--stdin"],
#         input=payload["text"], capture_output=True, text=True, timeout=600)
#     if proc.returncode != 0:
#         raise RuntimeError(proc.stderr.strip() or "summarizer failed")
#     return {"text": proc.stdout.strip()}




# ---------------- デモ用ハンドラ ----------------
# 承認ゲートのデモ用に、テンプレートへ publish（外向きの「投稿」）kind を
# 追加したもの。実在のアカウントへは送らず、ローカルの sink ファイルへ
# 「投稿されたつもり」の1行を記録する（ドライラン内で完結させるため）。

SINK_PATH = os.environ.get("TSUNAGU_DEMO_SINK", os.path.join(HERE, "posted.log"))


@handler("publish")
def handle_publish(payload):
    """デモ用 publish: 外部へは送らず、sink ファイルへ記録して done を返す。"""
    text = payload.get("text", "")
    stamp = time.strftime("%Y-%m-%d %H:%M:%S")
    with open(SINK_PATH, "a", encoding="utf-8") as f:
        f.write(f"[{stamp}] POSTED(dry-run sink): {text}\n")
    log(f"publish: posted to dry-run sink: {text}")
    return {"posted": True, "destination": "dry-run sink (local file, no real account)", "text": text}


# ---------------- メインループ ----------------

def process(job):
    kind = job["kind"]
    fn = HANDLERS.get(kind)
    if fn is None:
        # サーバー側の登録と HANDLERS が食い違う場合の安全策。
        # 黙って握り潰さず、理由つきで failed を返す。
        post_result(job, "failed",
                    {"error": f"no handler for kind: {kind}"})
        log(f"job {job['id']} kind={kind}: no handler, reported failed")
        return
    stop_beat = threading.Event()

    def _beat():
        while not stop_beat.wait(HEARTBEAT_SEC):
            try:
                heartbeat(job)
            except Exception as e:
                log(f"job {job['id']} heartbeat failed: {e}")

    beater = None
    if HEARTBEAT_SEC > 0:
        beater = threading.Thread(target=_beat, daemon=True)
        beater.start()
    try:
        result = fn(job.get("payload") or {})
        post_result(job, "done", result)
        log(f"job {job['id']} kind={kind} done")
    except Exception as e:
        try:
            post_result(job, "failed", {"error": str(e)})
        except Exception as e2:
            log(f"job {job['id']} result post failed: {e2}")
        log(f"job {job['id']} kind={kind} failed: {e}")
    finally:
        stop_beat.set()
        if beater:
            beater.join(timeout=2)


def main():
    if not WORKER_NAME:
        print("TSUNAGU_WORKER_NAME is required "
              "(set it in worker.env or the environment)", file=sys.stderr)
        return 2
    signal.signal(signal.SIGINT, lambda *_: _shutdown.set())
    signal.signal(signal.SIGTERM, lambda *_: _shutdown.set())
    log(f"worker {WORKER_NAME} started (server={SERVER_URL}, "
        f"kinds={sorted(HANDLERS)})")
    while not _shutdown.is_set():
        try:
            code, job = claim()
        except Exception as e:
            log(f"claim failed: {e}")
            _shutdown.wait(POLL_SEC)
            continue
        if code == 204:
            _shutdown.wait(POLL_SEC)
            continue
        if code == 403:
            log("worker not registered on the server (403). "
                "Register this name first (see docs/quickstart.md).")
            return 2
        if code == 401:
            log("unauthorized (401). Check TSUNAGU_TOKEN.")
            return 2
        if code != 200 or not job:
            log(f"claim returned {code}: {job}")
            _shutdown.wait(POLL_SEC)
            continue
        process(job)
    log("shutdown")
    return 0


if __name__ == "__main__":
    sys.exit(main())
