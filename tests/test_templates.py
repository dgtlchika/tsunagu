"""templates/ のサンプル定義が、サーバーの payload 契約と矛盾しないことを検証する。

実行: pytest（リポジトリルートから）。外部サービスは不要。
契約の正は v2/queue_server_v2.py の docstring（validate_payload）。
"""
import json
import os
import py_compile

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TEMPLATES = os.path.join(ROOT, "templates")

# kind ごとの必須 payload キー（サーバーの payload 契約の写し）
REQUIRED_PAYLOAD_KEYS = {
    "generate": ("prompt",),
    "classify": ("text", "labels"),
    "summary": ("text",),
    "review": ("text",),
    "consult": ("text",),
    "echo": ("text",),
}


def _requests_in(obj):
    """ジョブ定義 JSON から request オブジェクトをすべて取り出す。"""
    found = []
    if isinstance(obj, dict):
        if "kind" in obj and "payload" in obj:
            found.append(obj)
        for value in obj.values():
            found.extend(_requests_in(value))
    elif isinstance(obj, list):
        for value in obj:
            found.extend(_requests_in(value))
    return found


def _example_jsons():
    paths = []
    for dirpath, _dirs, files in os.walk(TEMPLATES):
        for name in files:
            if name.endswith(".json"):
                paths.append(os.path.join(dirpath, name))
    return sorted(paths)


def test_example_jsons_exist_and_parse():
    paths = _example_jsons()
    assert paths, "templates/ にサンプル JSON が無い"
    for path in paths:
        with open(path, encoding="utf-8") as f:
            json.load(f)


@pytest.mark.parametrize("path", _example_jsons())
def test_requests_follow_payload_contracts(path):
    with open(path, encoding="utf-8") as f:
        spec = json.load(f)
    requests = _requests_in(spec)
    assert requests, f"{path}: ジョブ定義が見つからない"
    for req in requests:
        kind = req["kind"]
        assert kind in REQUIRED_PAYLOAD_KEYS, f"{path}: 未知の kind {kind}"
        assert isinstance(req["payload"], dict)
        for key in REQUIRED_PAYLOAD_KEYS[kind]:
            assert key in req["payload"], f"{path}: kind={kind} に payload.{key} が無い"
        # 型のサンプルは冪等キーと side_effect の明示を必須とする
        assert req.get("idempotency_key"), f"{path}: idempotency_key が無い"
        assert req.get("side_effect") in ("read", "write"), f"{path}: side_effect が不正"


def test_template_files_exist():
    expected = [
        "README.md",
        "broadcast-review/README.md",
        "broadcast-review/ticket_template.md",
        "broadcast-review/jobs.example.json",
        "broadcast-review/run_broadcast.py",
        "broadcast-review/synthesis_template.md",
        "generate-verify-approve/README.md",
        "generate-verify-approve/pipeline.example.json",
        "generate-verify-approve/run_pipeline.py",
        "generate-verify-approve/verify_checklist.md",
        "generate-verify-approve/approval_note_template.md",
    ]
    for rel in expected:
        assert os.path.isfile(os.path.join(TEMPLATES, rel)), f"templates/{rel} が無い"


def test_runner_scripts_compile():
    for rel in ("broadcast-review/run_broadcast.py",
                "generate-verify-approve/run_pipeline.py"):
        py_compile.compile(os.path.join(TEMPLATES, rel), doraise=True)
