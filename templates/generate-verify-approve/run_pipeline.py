#!/usr/bin/env python3
"""生成→検算→承認: 生成の完了後に検算を派生させ、承認ゲートを通す。

使い方:
  python3 run_pipeline.py pipeline.json
      生成→検算まで進み、承認ゲートで止まる（終了コード 10）。
  python3 run_pipeline.py pipeline.json --approve-by <承認者> --approve-reason "<理由>"
      承認を記録し、書き込みジョブを投入する。

パイプライン定義の形式は pipeline.example.json を参照。
状態は pipeline_state-<案件ID>.json に残り、再実行すると続きから
処理する（各ジョブには冪等キーが付いているため二重登録されない）。
承認記録は approval_record-<案件ID>.json に残る。

設定は環境変数から読む（ワーカー参加キットと同じ作法）:
  TSUNAGU_SERVER_URL    キューサーバーの URL（既定 http://127.0.0.1:8790）
  TSUNAGU_TOKEN         作業用トークン（サーバーの QUEUE_TOKEN と同じ値）
"""
import argparse
import datetime
import hashlib
import json
import os
import sys
import time
import urllib.error
import urllib.request

SERVER_URL = os.environ.get("TSUNAGU_SERVER_URL", "http://127.0.0.1:8790").rstrip("/")
TOKEN = os.environ.get("TSUNAGU_TOKEN", "")
EXIT_AWAITING_APPROVAL = 10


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


def submit(request, label):
    status, created = queue_http("POST", "/jobs", request)
    if status not in (200, 201) or not created or "id" not in created:
        raise RuntimeError(f"{label}: submit failed (HTTP {status}): {created}")
    note = " (deduplicated)" if created.get("deduplicated") else ""
    print(f"{label}: job {created['id']} submitted{note}")
    return created["id"]


def wait_done(job_id, label, timeout_min, poll_sec):
    deadline = time.time() + timeout_min * 60
    while time.time() < deadline:
        status, job = queue_http("GET", f"/jobs/{job_id}")
        if status == 200 and job:
            if job["status"] == "done":
                print(f"{label}: job {job_id} done")
                return job
            if job["status"] in ("failed", "dead", "hold"):
                raise RuntimeError(f"{label}: job {job_id} ended with status={job['status']}")
        time.sleep(poll_sec)
    raise RuntimeError(f"{label}: job {job_id} timed out")


def load_json(path):
    if os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    return None


def save_json(path, data):
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
        f.write("\n")


def substitute(value, draft):
    if isinstance(value, str):
        return value.replace("{{DRAFT}}", draft)
    if isinstance(value, dict):
        return {k: substitute(v, draft) for k, v in value.items()}
    if isinstance(value, list):
        return [substitute(v, draft) for v in value]
    return value


def main():
    ap = argparse.ArgumentParser(description="生成→検算→承認パイプライン")
    ap.add_argument("pipeline_file", help="パイプライン定義（pipeline.example.json 形式）")
    ap.add_argument("--approve-by", help="承認者（actor）。指定時のみ書き込みへ進む")
    ap.add_argument("--approve-reason", help="承認の理由（reason）")
    ap.add_argument("--approve-ttl-hours", type=float, default=24, help="承認の有効期限（時間）")
    ap.add_argument("--timeout-min", type=float, default=30)
    ap.add_argument("--poll-sec", type=float, default=5)
    args = ap.parse_args()

    if bool(args.approve_by) != bool(args.approve_reason):
        print("--approve-by と --approve-reason は両方指定してください", file=sys.stderr)
        return 2

    with open(args.pipeline_file, encoding="utf-8") as f:
        spec = json.load(f)
    case_id = spec["case_id"]
    state_path = f"pipeline_state-{case_id}.json"
    state = load_json(state_path) or {"case_id": case_id}

    # 1. 生成
    if "generate_job_id" not in state:
        state["generate_job_id"] = submit(spec["generate"], "generate")
        save_json(state_path, state)
    gen_job = wait_done(state["generate_job_id"], "generate", args.timeout_min, args.poll_sec)
    draft = result_text(gen_job)
    state["draft"] = draft
    save_json(state_path, state)

    # 2. 検算（生成結果を埋めて派生）
    if "verify_job_id" not in state:
        verify_req = substitute(spec["verify"], draft)
        verify_req["payload"]["parent_job_id"] = state["generate_job_id"]
        state["verify_job_id"] = submit(verify_req, "verify")
        save_json(state_path, state)
    ver_job = wait_done(state["verify_job_id"], "verify", args.timeout_min, args.poll_sec)
    state["verify_result"] = result_text(ver_job)
    save_json(state_path, state)
    print("--- verify result ---")
    print(state["verify_result"])
    print("---------------------")

    # 3. 承認ゲート
    if "publish_job_id" not in state:
        if not args.approve_by:
            print("承認ゲート: 検算結果を確認し、承認する場合は次を実行してください。")
            print(f"  python3 run_pipeline.py {args.pipeline_file} "
                  f"--approve-by <承認者> --approve-reason \"<理由>\"")
            return EXIT_AWAITING_APPROVAL
        now = datetime.datetime.now(datetime.timezone.utc)
        record = {
            "case_id": case_id,
            "generate_job_id": state["generate_job_id"],
            "verify_job_id": state["verify_job_id"],
            "draft_sha256": hashlib.sha256(draft.encode()).hexdigest(),
            "publish_request": {
                "kind": spec["publish"]["kind"],
                "side_effect": spec["publish"].get("side_effect"),
                "idempotency_key": spec["publish"].get("idempotency_key"),
            },
            "actor": args.approve_by,
            "reason": args.approve_reason,
            "approved_at": now.isoformat(),
            "expires_at": (now + datetime.timedelta(hours=args.approve_ttl_hours)).isoformat(),
        }
        save_json(f"approval_record-{case_id}.json", record)
        print(f"approval recorded: approval_record-{case_id}.json")

        # 4. 書き込み
        state["publish_job_id"] = submit(spec["publish"], "publish")
        save_json(state_path, state)

    pub_job = wait_done(state["publish_job_id"], "publish", args.timeout_min, args.poll_sec)
    print("--- publish result ---")
    print(result_text(pub_job))
    print("pipeline complete")
    return 0


if __name__ == "__main__":
    sys.exit(main())
