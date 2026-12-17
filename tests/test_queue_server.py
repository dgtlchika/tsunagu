"""現行 queue_server の基本動作テスト（雛形）。

対象: ジョブ投入→claim→result→done の一連、kind 絞り込み、認証エラー。
"""


def test_health_needs_no_auth(client):
    status, body = client.call("GET", "/health", token=None)
    assert status == 200
    assert body == {"ok": True}


def test_submit_claim_result_done_flow(client):
    # 投入
    status, body = client.call("POST", "/jobs", {"kind": "generate", "payload": {"prompt": "hello"}})
    assert status == 201
    job_id = body["id"]

    # claim（generate を処理できるワーカー）
    status, body = client.call("GET", "/jobs/next?worker=worker-b")
    assert status == 200
    assert body["id"] == job_id
    assert body["kind"] == "generate"
    assert body["payload"] == {"prompt": "hello"}

    # 状態確認: claimed になっている
    status, body = client.call("GET", f"/jobs/{job_id}")
    assert status == 200
    assert body["status"] == "claimed"
    assert body["worker"] == "worker-b"

    # result 送信
    status, body = client.call("POST", f"/jobs/{job_id}/result", {"status": "done", "result": {"text": "ok"}})
    assert status == 200

    # 最終状態
    status, body = client.call("GET", f"/jobs/{job_id}")
    assert status == 200
    assert body["status"] == "done"
    assert body["result"] == {"text": "ok"}


def test_kind_filtering_by_worker(client):
    # classify ジョブを投入
    status, body = client.call("POST", "/jobs", {"kind": "classify", "payload": {"x": 1}})
    assert status == 201
    job_id = body["id"]

    # generate 専用ワーカーには渡らない（キューは空扱いで 204）
    status, _ = client.call("GET", "/jobs/next?worker=worker-b")
    assert status == 204

    # classify 対応ワーカーは取れる
    status, body = client.call("GET", "/jobs/next?worker=worker-d")
    assert status == 200
    assert body["id"] == job_id
    assert body["kind"] == "classify"


def test_claim_empty_queue_returns_204(client):
    status, _ = client.call("GET", "/jobs/next?worker=worker-b")
    assert status == 204


def test_auth_error_without_token(client):
    status, _ = client.call("POST", "/jobs", {"kind": "generate", "payload": {}}, token=None)
    assert status == 401
    status, _ = client.call("GET", "/jobs/next?worker=worker-b", token=None)
    assert status == 401


def test_auth_error_with_wrong_token(client):
    status, _ = client.call("POST", "/jobs", {"kind": "generate", "payload": {}}, token="wrong-token")
    assert status == 401


def test_submit_requires_kind(client):
    status, _ = client.call("POST", "/jobs", {"payload": {}})
    assert status == 400


def test_result_requires_claimed_state(client):
    status, body = client.call("POST", "/jobs", {"kind": "generate", "payload": {}})
    assert status == 201
    job_id = body["id"]
    # claim していないジョブへの result は 409
    status, _ = client.call("POST", f"/jobs/{job_id}/result", {"status": "done", "result": None})
    assert status == 409


def test_failed_result_flow(client):
    status, body = client.call("POST", "/jobs", {"kind": "summary", "payload": {"doc": "x"}})
    assert status == 201
    job_id = body["id"]
    status, body = client.call("GET", "/jobs/next?worker=worker-l")
    assert status == 200
    assert body["id"] == job_id
    status, _ = client.call("POST", f"/jobs/{job_id}/result", {"status": "failed", "result": {"error": "boom"}})
    assert status == 200
    status, body = client.call("GET", f"/jobs/{job_id}")
    assert body["status"] == "failed"
