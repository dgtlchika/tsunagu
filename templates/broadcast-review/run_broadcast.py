#!/usr/bin/env python3
"""同報レビュー: ジョブ定義ファイルを投入し、回答を回収する。

使い方:
  python3 run_broadcast.py jobs.json [--out answers] [--timeout-min 30]

ジョブ定義ファイルの形式は jobs.example.json を参照。
各レーンの回答は <out>/<レーン名>.md にそのまま保存する。
統合（一致点／相違点／独自の指摘への仕分け）は synthesis_template.md に
沿って人が行う。この スクリプトは投入と回収だけを担当する。

設定は環境変数から読む（ワーカー参加キットと同じ作法）:
  TSUNAGU_SERVER_URL    キューサーバーの URL（既定 http://127.0.0.1:8790）
  TSUNAGU_TOKEN         作業用トークン（サーバーの QUEUE_TOKEN と同じ値）
"""
import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request

SERVER_URL = os.environ.get("TSUNAGU_SERVER_URL", "http://127.0.0.1:8790").rstrip("/")
TOKEN = os.environ.get("TSUNAGU_TOKEN", "")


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


def result_text(job):
    """ジョブの result から回答本文を取り出す。"""
    result = job.get("result")
    if result is None:
        return ""
    if isinstance(result, str):
        return result
    if isinstance(result, dict):
        for key in ("text", "summary", "answer"):
            if isinstance(result.get(key), str):
                return result[key]
    return json.dumps(result, ensure_ascii=False, indent=2)


def main():
    ap = argparse.ArgumentParser(description="同報レビューの投入と回収")
    ap.add_argument("jobs_file", help="ジョブ定義ファイル（jobs.example.json 形式）")
    ap.add_argument("--out", default="answers", help="回答の保存先ディレクトリ")
    ap.add_argument("--timeout-min", type=float, default=30, help="全レーン完了までの上限（分）")
    ap.add_argument("--poll-sec", type=float, default=5, help="状態確認の間隔（秒）")
    args = ap.parse_args()

    with open(args.jobs_file, encoding="utf-8") as f:
        spec = json.load(f)
    entries = spec["jobs"]

    # 投入（冪等キー付きなので、再実行しても既存ジョブが返る）
    submitted = []  # (lane, job_id)
    for entry in entries:
        status, created = queue_http("POST", "/jobs", entry["request"])
        if status not in (200, 201) or not created or "id" not in created:
            print(f"{entry['lane']}: submit failed (HTTP {status}): {created}", file=sys.stderr)
            return 1
        note = " (deduplicated)" if created.get("deduplicated") else ""
        print(f"{entry['lane']}: job {created['id']} submitted{note}")
        submitted.append((entry["lane"], created["id"]))

    # 回収
    os.makedirs(args.out, exist_ok=True)
    deadline = time.time() + args.timeout_min * 60
    remaining = dict(submitted)
    while remaining and time.time() < deadline:
        for lane, job_id in list(remaining.items()):
            status, job = queue_http("GET", f"/jobs/{job_id}")
            if status != 200 or not job:
                continue
            if job["status"] == "done":
                path = os.path.join(args.out, lane + ".md")
                with open(path, "w", encoding="utf-8") as f:
                    f.write(result_text(job) + "\n")
                print(f"{lane}: done -> {path}")
                del remaining[lane]
            elif job["status"] in ("failed", "dead", "hold"):
                print(f"{lane}: job {job_id} ended with status={job['status']}", file=sys.stderr)
                del remaining[lane]
        if remaining:
            time.sleep(args.poll_sec)

    if remaining:
        print(f"timeout: still waiting for {sorted(remaining)}", file=sys.stderr)
        return 2
    print("all lanes collected")
    return 0


if __name__ == "__main__":
    sys.exit(main())
