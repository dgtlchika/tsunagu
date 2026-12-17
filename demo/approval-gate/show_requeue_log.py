#!/usr/bin/env python3
"""承認の監査記録（requeue_log）を表示する。引数があればそのジョブだけ。"""
import sqlite3
import sys

conn = sqlite3.connect("/tmp/tsunagu-demo/queue.db")
if len(sys.argv) > 1:
    rows = conn.execute(
        "SELECT job_id, actor, reason, from_status FROM requeue_log WHERE job_id=? ORDER BY id",
        (sys.argv[1],),
    ).fetchall()
else:
    rows = conn.execute(
        "SELECT job_id, actor, reason, from_status FROM requeue_log ORDER BY id"
    ).fetchall()
for job_id, actor, reason, from_status in rows:
    print(f"job {job_id}: actor={actor} reason={reason} from={from_status}")
if not rows:
    print("(no requeue records)")
