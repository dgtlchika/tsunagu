"""tools/scorecard.py のテスト。

最小の jobs／workers テーブルを持つ一時 DB を作り、集計値（件数・失敗率・
待ち時間分位点・締切遵守率・最終稼働）と Markdown／JSON 出力を検証する。
サーバーは起動しない（scorecard は読み取り専用の集計ツール）。
"""
import json
import os
import sqlite3
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SCORECARD = os.path.join(ROOT, "tools", "scorecard.py")

BASE = 1_700_000_000.0


def _make_db(path):
    conn = sqlite3.connect(path)
    conn.execute(
        """
        CREATE TABLE jobs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            kind TEXT NOT NULL,
            payload TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'queued',
            result TEXT,
            worker TEXT,
            created_at REAL NOT NULL,
            claimed_at REAL,
            finished_at REAL,
            deadline_at REAL
        )
        """
    )
    conn.execute(
        "CREATE TABLE workers (name TEXT PRIMARY KEY, last_seen REAL, "
        "last_kind TEXT)"
    )
    jobs = [
        # worker-a / generate: done（待ち10秒・処理30秒・締切遵守）
        ("generate", "done", "worker-a", BASE, BASE + 10, BASE + 40, BASE + 100),
        # worker-a / generate: failed（待ち20秒・処理10秒）
        ("generate", "failed", "worker-a", BASE, BASE + 20, BASE + 30, None),
        # worker-a / classify: done（待ち5秒・処理5秒・締切超過）
        ("classify", "done", "worker-a", BASE, BASE + 5, BASE + 10, BASE + 8),
        # worker-b / generate: done（待ち60秒・処理120秒）
        ("generate", "done", "worker-b", BASE, BASE + 60, BASE + 180, None),
        # 未 claim（worker なし）は集計対象外
        ("generate", "queued", None, BASE, None, None, None),
    ]
    conn.executemany(
        "INSERT INTO jobs (kind, status, worker, created_at, claimed_at, "
        "finished_at, deadline_at, payload) VALUES (?, ?, ?, ?, ?, ?, ?, '{}')",
        jobs,
    )
    conn.execute("INSERT INTO workers (name, last_seen, last_kind) "
                 "VALUES ('worker-a', ?, 'classify')", (BASE + 500,))
    conn.execute("INSERT INTO workers (name, last_seen, last_kind) "
                 "VALUES ('worker-b', ?, 'generate')", (BASE + 180,))
    conn.commit()
    conn.close()


def _run(db, tmp_path, extra=()):
    out_json = tmp_path / "card.json"
    out_md = tmp_path / "card.md"
    proc = subprocess.run(
        [sys.executable, SCORECARD, "--db", str(db),
         "--out-json", str(out_json), "--out-md", str(out_md), *extra],
        capture_output=True, text=True, timeout=30)
    assert proc.returncode == 0, proc.stderr
    return (json.loads(out_json.read_text(encoding="utf-8")),
            out_md.read_text(encoding="utf-8"))


def test_scorecard_values(tmp_path):
    db = tmp_path / "queue.db"
    _make_db(db)
    card, _ = _run(db, tmp_path)
    a = card["workers"]["worker-a"]
    # generate: done 1 + failed 1 → 失敗率 0.5
    g = a["kinds"]["generate"]
    assert g["processed"] == 2
    assert g["failure_rate"] == 0.5
    # 待ち時間は [10, 20] → 最近傍ランクで P50=10, P95=20
    assert g["wait_p50_sec"] == 10
    assert g["wait_p95_sec"] == 20
    # 処理時間の平均は (30 + 10) / 2 = 20
    assert g["duration_avg_sec"] == 20
    # 締切: generate は遵守 1/1、classify は超過 0/1
    assert g["deadline_compliance_rate"] == 1.0
    assert a["kinds"]["classify"]["deadline_compliance_rate"] == 0.0
    # worker-a 合計: 処理 3 件、失敗率 1/3
    assert a["total"]["processed"] == 3
    assert abs(a["total"]["failure_rate"] - (1 / 3)) < 1e-9
    # 最終稼働は workers.last_seen（BASE+500）がジョブ時刻より新しい
    assert a["last_active_at"] == BASE + 500
    b = card["workers"]["worker-b"]
    assert b["total"]["processed"] == 1
    assert b["last_active_at"] == BASE + 180
    # 全体は worker なしの queued を含まない
    assert card["jobs_total"]["processed"] == 4


def test_scorecard_markdown(tmp_path):
    db = tmp_path / "queue.db"
    _make_db(db)
    _, md = _run(db, tmp_path)
    assert "worker-a" in md
    assert "worker-b" in md
    assert "スコアカード" in md
    # 原価を含めない旨が明記される
    assert "原価" in md


def test_scorecard_metrics_merge(tmp_path):
    db = tmp_path / "queue.db"
    _make_db(db)
    metrics = tmp_path / "metrics.json"
    metrics.write_text(json.dumps({
        "hold": {"count": 2, "oldest_age_sec": 30.0},
        "fencing": {"mode": "transition", "legacy_result_count": 3},
        "idempotency": {"mode": "warn", "missing_key_warn_count": 4},
        "quota_snapshot": {"fresh": True},
        "kinds": {},
        "generated_at": BASE,
    }), encoding="utf-8")
    card, md = _run(db, tmp_path, extra=("--metrics", str(metrics)))
    assert card["system"]["hold"]["count"] == 2
    assert "hold 2 件" in md
