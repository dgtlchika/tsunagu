#!/usr/bin/env python3
"""tsunagu 成績表（スコアカード）生成ツール（読み取り専用）

キューの実測データを、ワーカーごとの「成績表」として集計します。
承認（人が判断する仕組み）の材料として、誰が・どの種別を・どれだけ・
どれくらいの待ち時間と失敗率で処理したかを見える化するものです。

データ源:
  --db PATH       キュー DB（SQLite）を読み取り専用で開いて集計する。
                  ワーカー × 種別の内訳は /metrics には無いため DB から取る。
  --metrics SRC   /metrics の JSON（ファイルパスまたは URL）を併せて
                  読み、全体指標（hold・フェンシング・冪等・クォータ鮮度）を
                  成績表の system 欄に含める。任意。

出力:
  --out-md PATH   Markdown の成績表を書く（省略時は標準出力）
  --out-json PATH JSON を書く（省略時は出力しない）

指標の定義はサーバーの /metrics と同一:
  待ち時間   = claimed_at - created_at（hold 中の時間を含む）
  処理時間   = finished_at - claimed_at（done/failed/dead のみ、平均）
  失敗率     = (failed + dead) / (done + failed + dead)
  締切遵守率 = deadline_at と finished_at があり done/failed/dead の
               ジョブのうち finished_at <= deadline_at の割合
  最終稼働   = workers テーブルの last_seen（無ければジョブの最終時刻）

原価（1件あたりコスト）は含めません。サブスク契約では「1件あたり原価」
の定義が未確定で、未確認の数字を出さないためです。
"""
import argparse
import json
import math
import os
import sqlite3
import sys
import time
import urllib.request
from datetime import datetime

FINISHED = ("done", "failed", "dead")


def percentile(values, pct):
    """サーバーと同じ最近傍ランク法。空なら None。"""
    if not values:
        return None
    s = sorted(values)
    idx = min(len(s) - 1, max(0, math.ceil(pct / 100 * len(s)) - 1))
    return s[idx]


def _agg(rows):
    """ジョブ行のリストを指標 dict に集計する。"""
    counts = {}
    waits, durations = [], []
    deadline_n = deadline_met = 0
    for r in rows:
        counts[r["status"]] = counts.get(r["status"], 0) + 1
        if r["claimed_at"] is not None:
            waits.append(r["claimed_at"] - r["created_at"])
        if (r["status"] in FINISHED and r["claimed_at"] is not None
                and r["finished_at"] is not None):
            durations.append(r["finished_at"] - r["claimed_at"])
        if (r["status"] in FINISHED and r["deadline_at"] is not None
                and r["finished_at"] is not None):
            deadline_n += 1
            if r["finished_at"] <= r["deadline_at"]:
                deadline_met += 1
    done = counts.get("done", 0)
    failed = counts.get("failed", 0)
    dead = counts.get("dead", 0)
    processed = done + failed + dead
    return {
        "counts": counts,
        "processed": processed,
        "done": done,
        "failed": failed,
        "dead": dead,
        "claimed_n": len(waits),
        "wait_avg_sec": (sum(waits) / len(waits)) if waits else None,
        "wait_p50_sec": percentile(waits, 50),
        "wait_p95_sec": percentile(waits, 95),
        "duration_avg_sec": (sum(durations) / len(durations)) if durations else None,
        "failure_rate": ((failed + dead) / processed) if processed else None,
        "deadline_n": deadline_n,
        "deadline_compliance_rate": (deadline_met / deadline_n) if deadline_n else None,
    }


def load_scorecard(db_path, days=None):
    uri = f"file:{db_path}?mode=ro"
    conn = sqlite3.connect(uri, uri=True)
    conn.row_factory = sqlite3.Row
    try:
        since = None
        cols = {r[1] for r in conn.execute("PRAGMA table_info(jobs)")}
        deadline_expr = "deadline_at" if "deadline_at" in cols else "NULL"
        sql = ("SELECT worker, kind, status, created_at, claimed_at, "
               f"finished_at, {deadline_expr} AS deadline_at "
               "FROM jobs WHERE worker IS NOT NULL")
        params = []
        if days:
            since = time.time() - days * 86400
            sql += " AND created_at >= ?"
            params.append(since)
        rows = [dict(r) for r in conn.execute(sql, params)]
        tables = {r[0] for r in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")}
        last_seen = {}
        if "workers" in tables:
            for r in conn.execute("SELECT name, last_seen FROM workers"):
                if r["last_seen"] is not None:
                    last_seen[r["name"]] = r["last_seen"]
    finally:
        conn.close()
    # 最終稼働は workers.last_seen とジョブ側の最終時刻の新しい方を採る
    # （workers テーブルが無い DB ではジョブ側だけで決まる）
    for r in rows:
        w = r["worker"]
        latest = max(x for x in (r["finished_at"], r["claimed_at"],
                                 r["created_at"]) if x is not None)
        if latest > last_seen.get(w, 0):
            last_seen[w] = latest
    by_worker_kind = {}
    by_worker = {}
    by_kind = {}
    for r in rows:
        by_worker_kind.setdefault((r["worker"], r["kind"]), []).append(r)
        by_worker.setdefault(r["worker"], []).append(r)
        by_kind.setdefault(r["kind"], []).append(r)
    workers = {}
    for name in sorted(set(by_worker) | set(last_seen)):
        workers[name] = {
            "last_active_at": last_seen.get(name),
            "total": _agg(by_worker.get(name, [])),
            "kinds": {
                kind: _agg(rs)
                for (w, kind), rs in sorted(by_worker_kind.items()) if w == name
            },
        }
    return {
        "generated_at": time.time(),
        "window_days": days,
        "workers": workers,
        "kinds_total": {k: _agg(rs) for k, rs in sorted(by_kind.items())},
        "jobs_total": _agg(rows),
    }


def load_metrics(src, token=""):
    if src.startswith("http://") or src.startswith("https://"):
        req = urllib.request.Request(src)
        if token:
            req.add_header("Authorization", f"Bearer {token}")
        with urllib.request.urlopen(req, timeout=15) as res:
            return json.loads(res.read().decode())
    with open(src, encoding="utf-8") as f:
        return json.load(f)


def _fmt_sec(v):
    return "—" if v is None else f"{v:.1f}"


def _fmt_rate(v):
    return "—" if v is None else f"{v * 100:.1f}%"


def _fmt_time(ts):
    if ts is None:
        return "—"
    return datetime.fromtimestamp(ts).astimezone().strftime("%Y-%m-%d %H:%M:%S %z")


def render_markdown(card, system=None):
    lines = []
    lines.append("# tsunagu スコアカード")
    lines.append("")
    lines.append(f"- 生成時刻: {_fmt_time(card['generated_at'])}")
    window = card["window_days"]
    lines.append(f"- 集計範囲: {'全期間' if not window else f'直近 {window} 日'}")
    t = card["jobs_total"]
    lines.append(f"- 全体: 処理 {t['processed']} 件（done {t['done']} / "
                 f"failed {t['failed']} / dead {t['dead']}）、"
                 f"失敗率 {_fmt_rate(t['failure_rate'])}")
    if system:
        hold = system.get("hold") or {}
        fenc = system.get("fencing") or {}
        idem = system.get("idempotency") or {}
        quota = system.get("quota_snapshot") or {}
        lines.append(f"- 全体指標（/metrics）: hold {hold.get('count', '—')} 件、"
                     f"フェンシング {fenc.get('mode', '—')}"
                     f"（旧形式 result {fenc.get('legacy_result_count', '—')} 件）、"
                     f"冪等 {idem.get('mode', '—')}"
                     f"（キー無し {idem.get('missing_key_warn_count', '—')} 件）、"
                     f"クォータ鮮度 {'fresh' if quota.get('fresh') else 'stale/不明'}")
    lines.append("")
    lines.append("## ワーカー別サマリ")
    lines.append("")
    lines.append("| ワーカー | 処理 | done | failed | dead | 失敗率 | "
                 "待ち P50(秒) | 待ち P95(秒) | 平均処理(秒) | 締切遵守率 | 最終稼働 |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|")
    for name, w in card["workers"].items():
        a = w["total"]
        lines.append(
            f"| {name} | {a['processed']} | {a['done']} | {a['failed']} | "
            f"{a['dead']} | {_fmt_rate(a['failure_rate'])} | "
            f"{_fmt_sec(a['wait_p50_sec'])} | {_fmt_sec(a['wait_p95_sec'])} | "
            f"{_fmt_sec(a['duration_avg_sec'])} | "
            f"{_fmt_rate(a['deadline_compliance_rate'])}"
            f"（n={a['deadline_n']}） | {_fmt_time(w['last_active_at'])} |")
    lines.append("")
    lines.append("## ワーカー × 種別")
    lines.append("")
    lines.append("| ワーカー | 種別 | 処理 | done | failed | dead | 失敗率 | "
                 "待ち P50(秒) | 待ち P95(秒) | 平均処理(秒) | 締切遵守率 |")
    lines.append("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for name, w in card["workers"].items():
        for kind, a in w["kinds"].items():
            lines.append(
                f"| {name} | {kind} | {a['processed']} | {a['done']} | "
                f"{a['failed']} | {a['dead']} | {_fmt_rate(a['failure_rate'])} | "
                f"{_fmt_sec(a['wait_p50_sec'])} | {_fmt_sec(a['wait_p95_sec'])} | "
                f"{_fmt_sec(a['duration_avg_sec'])} | "
                f"{_fmt_rate(a['deadline_compliance_rate'])}（n={a['deadline_n']}） |")
    lines.append("")
    lines.append("## 読み方")
    lines.append("")
    lines.append("- 指標の定義はサーバーの /metrics と同一（待ち時間は hold 中の"
                 "時間を含む。締切遵守率は hold 中のジョブを母数に入れない）。")
    lines.append("- 原価（1件あたりコスト）は、サブスク契約での定義が未確定の"
                 "ため含めていない。")
    lines.append("- この成績表は読み取り専用の集計で、キューの受理挙動には"
                 "影響しない。")
    lines.append("")
    return "\n".join(lines)


def main(argv=None):
    ap = argparse.ArgumentParser(description="tsunagu scorecard (read-only)")
    ap.add_argument("--db", required=True, help="queue DB path (SQLite)")
    ap.add_argument("--metrics", help="/metrics JSON file path or URL")
    ap.add_argument("--token", default=os.environ.get("QUEUE_TOKEN", ""),
                    help="token for --metrics URL (or QUEUE_TOKEN env)")
    ap.add_argument("--days", type=float, default=None,
                    help="only jobs created within the last N days")
    ap.add_argument("--out-md", help="write Markdown here (default: stdout)")
    ap.add_argument("--out-json", help="write JSON here")
    args = ap.parse_args(argv)

    card = load_scorecard(args.db, days=args.days)
    system = None
    if args.metrics:
        m = load_metrics(args.metrics, token=args.token)
        system = {k: m.get(k) for k in
                  ("hold", "fencing", "idempotency", "quota_snapshot", "kinds",
                   "generated_at")}
        card["system"] = system
    md = render_markdown(card, system=system)
    if args.out_md:
        with open(args.out_md, "w", encoding="utf-8") as f:
            f.write(md)
    else:
        print(md)
    if args.out_json:
        with open(args.out_json, "w", encoding="utf-8") as f:
            json.dump(card, f, ensure_ascii=False, indent=2)
    return 0


if __name__ == "__main__":
    sys.exit(main())
