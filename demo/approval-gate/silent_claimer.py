#!/usr/bin/env python3
"""デモ用「沈黙するワーカー」の再現スクリプト。

ジョブを claim したあと、結果（result）を報告せずに終了する。
外向きの仕事では「投稿できたのか、できていないのか分からない」状態が
いちばん危ない。承認ゲート（書き込みガード）はこの沈黙を検知して、
ジョブを自動再実行せず hold（結果照合待ち）に送る。
"""
import json
import os
import sys
import urllib.error
import urllib.request

SERVER = os.environ.get("TSUNAGU_SERVER_URL", "http://127.0.0.1:8899").rstrip("/")
AUTH = os.environ.get("TSUNAGU_TOKEN", "")
WORKER = os.environ.get("TSUNAGU_WORKER_NAME", "demo-publisher")
COUNT = int(sys.argv[1]) if len(sys.argv) > 1 else 2


def claim():
    req = urllib.request.Request(f"{SERVER}/jobs/next?worker={WORKER}")
    if AUTH:
        req.add_header("Authorization", f"Bearer {AUTH}")
    try:
        with urllib.request.urlopen(req, timeout=10) as res:
            if res.status == 204:
                return None
            return json.loads(res.read().decode())
    except urllib.error.HTTPError as e:
        if e.code == 204:
            return None
        raise


def main():
    for _ in range(COUNT):
        job = claim()
        if job is None:
            print("  (no queued job)")
            continue
        text = (job.get("payload") or {}).get("text", "")
        print(f"  claimed job {job['id']} (kind={job['kind']}): {text}")
        print("  -> this worker goes silent without reporting a result (outcome unknown)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
