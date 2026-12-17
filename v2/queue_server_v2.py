#!/usr/bin/env python3
"""Pull型キューサーバー v2（host-2）

重い推論ジョブをキューに積み、ワーカーが取りに来る（Pull型）ための
最小サービス。Python標準ライブラリのみで動作する。設計正本は
queue_v2_design_20261203.md。段階移行のため、v2 の各機能は環境変数
フラグで個別に有効化する。全フラグ off のとき v1 と同一挙動になる。

環境変数:
  QUEUE_BIND  バインドアドレス（既定 127.0.0.1）
  QUEUE_PORT  ポート（既定 8790）
  QUEUE_DB    SQLiteファイルの場所（既定 /var/lib/tsunagu-queue/queue.db）
  QUEUE_TOKEN 認証トークン（必須。Authorization: Bearer <token>）
  CLAIM_TIMEOUT_SEC  claimed のまま放置されたジョブを queued に戻す秒数（既定 1800）
  QUEUE_VALIDATION   off|warn|enforce（既定 off）。payload スキーマ検証の段階。
                     既定 off では検証しない。warn は受理して違反を記録し、
                     enforce のときだけ投入を 400 で拒否する（C5: docstring を実装に一致）
  QUEUE_VALIDATION_LOG  warn 時の違反記録ファイル（既定: DB と同じ場所の validation_warnings.log）
  QUEUE_SCHEMA_V2    1 で jobs への列追加と workers テーブル新設を行う（他の v2 フラグが on でも自動有効）
  QUEUE_RETRY        1 で失敗分類・自動リトライ・デッドレターを有効化
  QUEUE_PRIORITY     1 で優先度・エージング・締切の扱いを有効化
  QUEUE_ROUTES       1 で WORKER_ROUTES（登録制・フェイルオーバー・last_seen）を有効化
  QUEUE_QUOTA        1 で quota_snapshot.json 連動の振り分けルールを有効化
  QUEUE_QUOTA_SNAPSHOT  スナップショットのパス（既定: DB と同じ場所の quota_snapshot.json）
  QUEUE_FENCING      transition（既定）|enforce。result のフェンシング照合の段階。
                     enforce では worker と lease_id を必須とし不一致・未送信を拒否する。
                     transition では明示された worker/lease_id の不一致は常に拒否し、
                     未送信の旧ワーカー形式だけを受理して FENCING_WARN を記録する
                     （既存ワーカーが lease を送るようになったら enforce へ切り替える）。
  QUEUE_WRITE_GUARD  1 で書き込みジョブの結果不明ガードを有効化（設計追補
                     D-20261207-1）。side_effect="write" のジョブは stale claim の
                     回収で queued に戻さず hold（結果照合待ち）へ送る。既定 off では
                     従来どおり queued/dead へ回収する。ガード有効時、side_effect
                     未申告のジョブは安全側に倒して write 扱いとする（未申告を
                     read 扱いにすると申告漏れでガードを素通りできるため。
                     2026-12-07 第2ラウンドで変更）
                     ※意味論（2026-12-07 第3ラウンドで明記）: ガードの hold は
                     stale claim の回収時にのみ発生し、通常の claim・実行は
                     止めない。未申告=write の判定も回収時の hold 送りにのみ
                     効く。hold からの復帰は requeue（承認記録つき）でのみ行う
  QUEUE_PROPOSAL_HOLD  1 で割り振り判定に失敗したジョブの提案扱いを有効化
                     （設計追補 D-20261207-2）。引き受け手が構成上存在しない
                     kind の queued ジョブを、既定実行に流さず hold へ送って
                     人の判断に回す。既定 off
  QUEUE_PROPOSAL_GRACE_SEC  提案扱いの猶予秒数（既定 0）
  QUEUE_ADMIN_TOKEN  requeue（承認操作）専用の管理者トークン。設定時は
                     POST /jobs/{id}/requeue はこのトークンでのみ受理し、
                     作業用トークン（QUEUE_TOKEN）だけでは 401 とする。
                     未設定時は従来どおり作業用トークンで受理する（後方互換）。
                     actor 文字列は管理者トークン保持者の自己申告であり、
                     個人への結びつけは D3 本体（後段）で扱う
  QUEUE_IDEMPOTENCY  off（既定）|warn|enforce。書き込みジョブの
                     idempotency_key 提出の段階。warn はキー無しでも受理し
                     IDEMPOTENCY_WARN を記録する（観察期間用）。enforce は
                     書き込みジョブのキー無し投入を 400 で拒否する。
                     「書き込み」は effective_side_effect と同じ判定
                     （ガード有効時の未申告は write 扱い）。読み取りは対象外
  QUEUE_WORKERS      参加キット用のワーカー登録（コード編集なしで登録する
                     ための環境変数）。書式は "name=kind1,kind2;name2=kind3"。
                     WORKER_KINDS へマージし、WORKER_ROUTES に無い名前は
                     pool="custom" で追加する。KIND_ORDER に無い kind の
                     順序表には末尾へ追加する（新規参加者はフェイルオーバー
                     の最後尾が既定）。未設定時は従来どおりコード内の
                     固定表のみが有効（本番の登録には影響しない）
  QUEUE_WRITE_LANE   off（既定）|warn|enforce。書き込みレーンのドメイン
                     直列化（設計追補 D-20261207-1、第7ラウンド項目2）。
                     書き込みジョブは投入時の domain（宛先）を正規化した
                     domain_key で直列化し、同一ドメインは同時に claimed
                     1件までに制限する。warn は競合を数えて記録するだけで
                     claim は止めない。enforce は占有中ドメインの書き込み
                     ジョブと、正規化できる宛先を持たない書き込みジョブを
                     claim 対象から外す（正規化できない宛先は書き込み
                     レーンに入れない）。読み取りジョブは対象外。占有は
                     claimed の間だけであり、queued（承認待ちを含む）は
                     レーンを占有しない（D-20261207-4）
  QUEUE_APPROVAL     off（既定）|warn|enforce。承認の結びつけ（設計追補
                     D-20261207-3 本体、第7ラウンド項目4）。承認は
                     ジョブID＋宛先（domain_key）＋内容ハッシュ＋有効期限
                     に結びつけて approvals テーブルへ記録する。
                     requires_approval なジョブは、有効な承認（期限内・
                     内容ハッシュ一致）が無ければ claim できない（enforce）。
                     warn は claim を止めず、承認の欠落を数えて記録する。
                     off では承認系エンドポイント自体が 404 になる
  QUEUE_HUMANEYES    1 で人の目シャドーを有効化（2026-12-13、確定版設計
                     tsunagu_humaneyes_design_final_20261213）。投入時の
                     事前タグ（pre_tags）と完了時の成果指標（outcome）を、
                     本体 DB とは別のサイドカーへ記録だけする。claim・
                     ルーティングの挙動は一切変えない。既定 off では
                     pre_tags は無視し、専用エンドポイントは 404 になる
  QUEUE_HUMANEYES_DB サイドカー DB のパス（既定: DB と同じ場所の
                     queue_sidecar.db）

API:
  POST /jobs                {kind, payload, priority?, deadline_at?, on_expire?, max_attempts?, idempotency_key?,
                             side_effect?: "read"|"write", domain?: string, requires_approval?: bool} -> 201 {id}
                            domain は書き込みジョブの宛先（アカウント／ブログ／repo 等）。
                            サーバーが domain_key へ正規化して保存し、書き込みレーンの
                            直列化と承認の宛先結びつけに使う。requires_approval は
                            QUEUE_APPROVAL の承認が無いと claim できないジョブの申告
                            pre_tags（QUEUE_HUMANEYES 有効時）: 投入時に機械的に決まる事前タグ
                            {task_mode?, blast_radius?, input_volume?, has_oracle?, unmeasurable_gate?}。
                            サイドカーへ記録するだけで、割り振りには使わない
                            同一 idempotency_key の再送は二重登録せず既存 id を 200 {id, deduplicated: true} で返す
  GET  /jobs/next?worker=X  取得可能な最優先の queued を原子的に claimed にして返す。無ければ 204。
                            応答には worker, lease_id, generation を含む。未登録ワーカーは 403
  POST /jobs/{id}/result    {status: "done"|"failed", result: ..., error_class?: "transient"|"permanent",
                             worker?: string, lease_id?: string, generation?: int} -> 200
                            200 は DB commit 完了後にだけ返す。同一 done の再送は結果を上書きせず 200 を返す
                            QUEUE_HUMANEYES 有効時は任意項目 outcome {first_pass?: bool, rework?: bool}
                            を付けると、status=done の確定時に成果指標としてサイドカーへ記録する
  POST /jobs/{id}/outcome   {first_pass?: bool, rework?: bool, source?: string} -> 201
                            （QUEUE_HUMANEYES 有効時のみ。外部の検証係が成果指標を後から記録する）
  GET  /jobs/{id}/shadow    事前タグと成果指標の記録を返す（QUEUE_HUMANEYES 有効時のみ）
  POST /jobs/{id}/heartbeat {worker, lease_id, state?: "working"|"waiting_external"|"waiting_human"} -> 200。
                            claim のリースを延長する（claimed_at を現在時刻へ）。
                            state はハートビートの状態分離（D-20261207-1）: ワーカーの
                            現在状態を workers.last_state に記録する。省略時は従来どおり
  POST /jobs/{id}/requeue   dead／failed／hold ジョブを queued に戻す。
                            failed の手動復帰は第7ラウンドで追加（本人決定
                            2026-12-08）。dead と同じく QUEUE_RETRY とは独立に、
                            管理者トークン＋承認記録つきでのみ可能。
                            hold／dead／failed のいずれも、承認者（actor）と理由（reason）
                            の両方が無いと 400 で拒否する（第4ラウンドで dead にも
                            必須化。hold 経由の迂回を塞ぐ）。復帰は requeue_log へ
                            記録し、状態遷移と同一トランザクションで確定させる。
                            QUEUE_ADMIN_TOKEN 設定時は管理者トークンでのみ受理する
  POST /jobs/{id}/approve   承認の記録（QUEUE_APPROVAL 有効時、管理者系のみ）。
                            {actor, reason, expires_in_sec?} -> 201 {id, job_id, content_hash, expires_at}。
                            承認はその時点の内容（kind＋payload＋宛先）から計算した
                            内容ハッシュに結びつく。投入後に内容が変わっていたら 409
  POST /approvals/{id}/revoke  承認の取り消し（管理者系のみ）。{actor, reason} -> 200。
                            削除はせず status='revoked' と取り消し記録を残す
  GET  /approvals           承認の一覧（job_id／status で絞れる）。各行に valid
                            （有効・期限内・内容一致）を付ける
  GET  /jobs/{id}           ジョブの状態を返す
  GET  /jobs?status=X       指定ステータスのジョブ一覧（QUEUE_RETRY 有効時）
  GET  /metrics             種別ごとの計測（D-20261207-5）: 状態別件数、平均待ち時間
                            （投入→claim）と P50／P95、平均処理時間（claim→完了）、
                            失敗率、締切遵守率を返す。トップレベルに hold 合計と
                            最古 hold の経過秒数も含む。応答の definitions に
                            各指標の定義（待ち時間は hold 中の時間を含むか等）を
                            明記する（第3ラウンド）
  GET  /health              認証不要。DB の実状態（status 別件数、最古 queued の経過秒数、
                            claim 可能件数、stale claimed 件数）を返す。DB 読取失敗時は 503

payload 契約（サーバーが唯一の正）:
  generate: {"prompt": 空でない文字列}
  classify: {"text": 空でない文字列, "labels": 空でない文字列の配列}
  summary:  {"text": 空でない文字列}
  review:   {"text": 空でない文字列, "focus"?: 観点（文字列）, "instruction"?: 指示（文字列）}
  consult:  {"text": 空でない文字列}
  echo:     {"text": 空でない文字列}（参加キットのサンプル kind。
            受け取った text をそのまま返すワーカーの動作確認用）
  payload は JSON オブジェクトであること。未知の kind は不正。
  任意キーは検証しない（未知の追加キーは素通し）。
  ※この契約の検証は QUEUE_VALIDATION が warn|enforce のときだけ行う（既定 off では検証しない）。
"""
import hashlib
import json
import math
import os
import re
import sqlite3
import sys
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

BIND = os.environ.get("QUEUE_BIND", "127.0.0.1")
PORT = int(os.environ.get("QUEUE_PORT", "8790"))
DB_PATH = os.environ.get("QUEUE_DB", "/var/lib/tsunagu-queue/queue.db")
TOKEN = os.environ.get("QUEUE_TOKEN", "")
CLAIM_TIMEOUT = int(os.environ.get("CLAIM_TIMEOUT_SEC", "1800"))

VALIDATION = os.environ.get("QUEUE_VALIDATION", "off")  # off | warn | enforce
SCHEMA_V2 = os.environ.get("QUEUE_SCHEMA_V2", "0") == "1"
RETRY = os.environ.get("QUEUE_RETRY", "0") == "1"
PRIORITY = os.environ.get("QUEUE_PRIORITY", "0") == "1"
ROUTES = os.environ.get("QUEUE_ROUTES", "0") == "1"
QUOTA = os.environ.get("QUEUE_QUOTA", "0") == "1"
# 段階導入（2026-12-07）: QUEUE_ROUTES_KINDS に列挙した kind だけ ROUTES の
# 割り当て（フェイルオーバー順）に従い、それ以外の kind は従来の
# WORKER_KINDS 経路で処理する。未指定なら全 kind が ROUTES 対象（従来動作）。
ROUTES_KINDS = {k.strip() for k in os.environ.get("QUEUE_ROUTES_KINDS", "").split(",") if k.strip()}
WRITE_GUARD = os.environ.get("QUEUE_WRITE_GUARD", "0") == "1"
# D-20261207-2: 割り振り判定に失敗した（引き受け手が構成上存在しない）kind の
# ジョブを既定実行に流さず、提案扱いとして hold へ送る。既定 off
PROPOSAL_HOLD = os.environ.get("QUEUE_PROPOSAL_HOLD", "0") == "1"
# 学習ループの核（第7ラウンド。本人発案 2026-12-08、概念メモ
# tsunagu_learning_loop_concept_20261208 の 1／2／5）:
# QUEUE_KNOWLEDGE=1 で claim 台帳（知識の有効期間つき記録）を有効化する。
# QUEUE_LEARNING=1 で改善案の自動起案（draft のみ。自動有効化はしない。
# 採用は承認ゲートを通す前提）を有効化する。どちらも既定 off。
KNOWLEDGE = os.environ.get("QUEUE_KNOWLEDGE", "0") == "1"
LEARNING = os.environ.get("QUEUE_LEARNING", "0") == "1"
# 第7ラウンド 項目2（D-20261207-1／4）: 書き込みレーンのドメイン直列化。
# off | warn | enforce（既定 off）。詳細はモジュール docstring を参照。
WRITE_LANE = os.environ.get("QUEUE_WRITE_LANE", "off")
# 第7ラウンド 項目4（D-20261207-3 本体）: 承認の結びつけ。
# off | warn | enforce（既定 off）。詳細はモジュール docstring を参照。
APPROVAL = os.environ.get("QUEUE_APPROVAL", "off")
APPROVAL_DEFAULT_TTL_SEC = int(os.environ.get("QUEUE_APPROVAL_TTL_SEC", "3600"))
APPROVAL_MAX_TTL_SEC = 7 * 86400
# 人の目シャドー（2026-12-13）: 投入時の事前タグと完了時の成果指標を
# 本体 DB とは別のサイドカーへ記録だけする。claim・ルーティングの
# 挙動は一切変えない。既定 off。off では pre_tags は無視し、
# 専用エンドポイント（outcome／shadow）は 404 になる。
HUMANEYES = os.environ.get("QUEUE_HUMANEYES", "0") == "1"
HUMANEYES_DB = os.environ.get("QUEUE_HUMANEYES_DB", "")
LEARNING_CAUSE_THRESHOLD = int(os.environ.get("QUEUE_LEARNING_CAUSE_THRESHOLD", "20"))
LEARNING_SWEEP_INTERVAL_SEC = int(os.environ.get("QUEUE_LEARNING_SWEEP_INTERVAL_SEC", "300"))
PROPOSAL_GRACE_SEC = int(os.environ.get("QUEUE_PROPOSAL_GRACE_SEC", "0"))
ANY_V2 = SCHEMA_V2 or RETRY or PRIORITY or ROUTES or QUOTA or WRITE_GUARD or PROPOSAL_HOLD
FENCING = os.environ.get("QUEUE_FENCING", "transition")  # transition | enforce
# 第4ラウンド（Q-20261207-13）: requeue 専用の管理者トークン。未設定時は
# 従来どおり作業用トークンで受理する（後方互換）。設定時は作業用トークン
# だけでは requeue できないため、ワーカーが自分のジョブを自分で戻す経路は
# 存在しない。actor の個人への結びつけまでは担保しない（D3 本体で扱う）
ADMIN_TOKEN = os.environ.get("QUEUE_ADMIN_TOKEN", "")
# 第4ラウンド: 書き込みジョブの冪等キー提出の段階。off | warn | enforce
IDEMPOTENCY = os.environ.get("QUEUE_IDEMPOTENCY", "off")  # off | warn | enforce

# 第4ラウンド: hold 滞留アラートの閾値（stall-watch 手順 2c と同一値）。
# 最古 hold がこの秒数を超えたら報告対象。件数がこの数以上でも報告対象。
# 第5ラウンド (A-1): 最古 hold の経過が続く限り、最終通知からこの秒数が
# 経過したら再通知する（stall-watch 手順 2c の条件 (d) と同一値）。
HOLD_ALERT_AGE_SEC = 3600
HOLD_ALERT_COUNT = 5
HOLD_ALERT_RENOTIFY_SEC = 86400

# 観察用カウンタ（サーバー起動からの累計。/metrics で公開する）。
# フェンシング legacy（worker/lease 無しの result 受理）と冪等キー欠落の
# warn 期間中の件数を数え、enforce 化の判断材料にする。再起動で 0 に戻る。
# 第5ラウンド (A-2): enforce 切替の判定は絶対値ではなく「24 時間の増分」
# で行うため、/metrics に観察開始時刻（since = サーバー起動時刻）を含める。
import threading as _threading
_COUNTERS_LOCK = _threading.Lock()
_COUNTERS = {"fencing_legacy_results": 0, "idempotency_missing_keys": 0,
             "write_lane_conflicts": 0, "approval_missing": 0}
_COUNTERS_SINCE = time.time()


def _bump_counter(name):
    with _COUNTERS_LOCK:
        _COUNTERS[name] += 1


def _read_counters():
    with _COUNTERS_LOCK:
        return dict(_COUNTERS)

_DB_DIR = os.path.dirname(DB_PATH) or "."
VALIDATION_LOG = os.environ.get("QUEUE_VALIDATION_LOG", os.path.join(_DB_DIR, "validation_warnings.log"))
QUOTA_SNAPSHOT = os.environ.get("QUEUE_QUOTA_SNAPSHOT", os.path.join(_DB_DIR, "quota_snapshot.json"))


# ---- 人の目シャドー: サイドカー（本体 DB とは別ファイル） ----
# 記録は全て「本体を止めない」が原則: 書き込みに失敗しても警告を
# 残すだけで、投入・結果処理・claim は従来どおり進む。

def _humaneyes_db_path():
    if HUMANEYES_DB:
        return HUMANEYES_DB
    return os.path.join(_DB_DIR, "queue_sidecar.db")


def _humaneyes_conn():
    """サイドカー DB への接続。テーブルは冪等に用意する。"""
    conn = sqlite3.connect(_humaneyes_db_path(), timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS job_tags (
            job_id INTEGER PRIMARY KEY,
            task_mode TEXT,
            blast_radius TEXT,
            input_volume TEXT,
            has_oracle INTEGER,
            unmeasurable_gate INTEGER,
            recorded_at REAL NOT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS job_outcomes (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            job_id INTEGER NOT NULL,
            first_pass INTEGER,
            rework INTEGER,
            recorded_at REAL NOT NULL,
            source TEXT
        )
        """
    )
    conn.execute("CREATE INDEX IF NOT EXISTS idx_job_outcomes_job ON job_outcomes(job_id)")
    return conn


# 事前タグの契約: 投入時に機械的に決まる値だけを受ける。結果を見て
# から付けることはできない（冪等キー再送時も初回のタグを保持する）。
_PRE_TAG_ENUMS = {
    "task_mode": ("implement", "research", "writing"),
    "blast_radius": ("single", "multi"),
    "input_volume": ("small", "medium", "large"),
}
_PRE_TAG_BOOLS = ("has_oracle", "unmeasurable_gate")


def validate_pre_tags(raw):
    """戻り値: (tags, error)。raw が None なら (None, None)（タグ無し）。"""
    if raw is None:
        return None, None
    if not isinstance(raw, dict):
        return None, "pre_tags must be an object"
    tags = {}
    for key, value in raw.items():
        if key in _PRE_TAG_ENUMS:
            if value not in _PRE_TAG_ENUMS[key]:
                return None, f"pre_tags.{key} must be one of {sorted(_PRE_TAG_ENUMS[key])}"
            tags[key] = value
        elif key in _PRE_TAG_BOOLS:
            if not isinstance(value, bool):
                return None, f"pre_tags.{key} must be a boolean"
            tags[key] = value
        else:
            return None, f"pre_tags has unknown key: {key}"
    return tags, None


def validate_outcome(raw):
    """戻り値: (outcome, error)。raw が None なら (None, None)。"""
    if raw is None:
        return None, None
    if not isinstance(raw, dict):
        return None, "outcome must be an object"
    for key in raw:
        if key not in ("first_pass", "rework"):
            return None, f"outcome has unknown key: {key}"
    outcome = {}
    for key in ("first_pass", "rework"):
        if key in raw:
            if not isinstance(raw[key], bool):
                return None, f"outcome.{key} must be a boolean"
            outcome[key] = raw[key]
    if not outcome:
        return None, "outcome must include first_pass and/or rework"
    return outcome, None


def _humaneyes_record_tags(job_id, tags):
    """タグの記録。first-write-wins（INSERT OR IGNORE）。失敗しても本体は止めない。"""
    try:
        with _humaneyes_conn() as conn:
            conn.execute(
                "INSERT OR IGNORE INTO job_tags "
                "(job_id, task_mode, blast_radius, input_volume, has_oracle, unmeasurable_gate, recorded_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    job_id,
                    tags.get("task_mode"),
                    tags.get("blast_radius"),
                    tags.get("input_volume"),
                    (1 if tags["has_oracle"] else 0) if "has_oracle" in tags else None,
                    (1 if tags["unmeasurable_gate"] else 0) if "unmeasurable_gate" in tags else None,
                    time.time(),
                ),
            )
    except Exception as e:
        print(f"HUMANEYES_WARN tag record failed for job {job_id}: {e}", file=sys.stderr, flush=True)


def _humaneyes_record_outcome(job_id, outcome, source):
    """成果指標の記録（追記型）。失敗しても本体は止めない。"""
    try:
        with _humaneyes_conn() as conn:
            conn.execute(
                "INSERT INTO job_outcomes (job_id, first_pass, rework, recorded_at, source) "
                "VALUES (?, ?, ?, ?, ?)",
                (
                    job_id,
                    (1 if outcome["first_pass"] else 0) if "first_pass" in outcome else None,
                    (1 if outcome["rework"] else 0) if "rework" in outcome else None,
                    time.time(),
                    source,
                ),
            )
    except Exception as e:
        print(f"HUMANEYES_WARN outcome record failed for job {job_id}: {e}", file=sys.stderr, flush=True)

FAILOVER_STALE_SEC = 1800          # 副ワーカーが主の kind を取れるまでの主の沈黙（30分）
QUOTA_STALE_SEC = 6 * 3600         # スナップショットがこれより古ければルール無効（fail-open）
BACKOFF = [60, 300, 900]           # リトライ間隔（秒）
GROQ_DAILY_LIMIT_DEFAULT = 950

# v1 互換の固定表（QUEUE_ROUTES off のときに使う）
WORKER_KINDS = {
    "worker-d": ("classify", "summary"),
    "worker-f": ("classify", "summary"),
    "worker-e": ("classify", "summary"),
    "worker-a": ("generate",),
    # 本番実績のある Mac ワーカー（2026-12-04 監査で登録漏れを確認し追加。
    # mac_worker.py は generate/classify/summary の3種を処理する）
    "worker-c": ("classify", "summary"),  # 2026-12-07 本人決定: 生成は worker-a に一本化、Mac は generate から除外
    # dot（ChatGPT Plus の Codex）をレビュー専用ワーカーとして登録（2026-12-05）
    "worker-i": ("review",),
    # worker-j (ChatGPT Codex on worker-a) review worker (2026-12-07)
    "worker-j": ("review",),
    # Duet（Claude Pro の Claude Code ヘッドレス）を相談専用ワーカーとして登録（2026-12-05）
    "worker-h": ("consult",),
    # worker-k（Claude Pro の Claude Code ヘッドレス、worker-a）を
    # レビュー・相談ワーカーとして登録（2026-12-07）
    "worker-k": ("review", "consult"),
}

# v2 のルーティング表（QUEUE_ROUTES on のときに使う）
WORKER_ROUTES = {
    "worker-a":      {"kinds": ("generate",),           "pool": "local",  "enabled": True},
    "worker-e":        {"kinds": ("classify", "summary"), "pool": "groq",   "enabled": True},
    "worker-d":   {"kinds": ("classify", "summary"), "pool": "local",  "enabled": True},
    "worker-f": {"kinds": ("classify", "summary"), "pool": "gemini", "enabled": True},
    "worker-c":     {"kinds": ("classify", "summary"), "pool": "local", "enabled": True},  # 2026-12-07 generate 除外（上記 WORKER_KINDS と同じ）
    "worker-i":       {"kinds": ("review",),                         "pool": "codex", "enabled": True},
    "worker-j": {"kinds": ("review",),                         "pool": "codex", "enabled": True},
    "worker-h":        {"kinds": ("consult",),                        "pool": "claude", "enabled": True},
}
# 移行措置：旧名を新名の別名として受ける（ワーカー改名後に外す）
WORKER_ALIASES = {"worker-b": "worker-a", "worker-a-01": "worker-a"}
KIND_ORDER = {
    "generate": ["worker-a"],
    "classify": ["worker-f", "worker-e", "worker-d"],
    "summary":  ["worker-f", "worker-e", "worker-d"],
    "review":   ["worker-i", "worker-j"],
    "consult":  ["worker-h"],
}

V2_COLUMNS = [
    ("priority", "INTEGER NOT NULL DEFAULT 0"),
    ("deadline_at", "REAL"),
    ("on_expire", "TEXT NOT NULL DEFAULT 'escalate'"),
    ("attempts", "INTEGER NOT NULL DEFAULT 0"),
    ("max_attempts", "INTEGER NOT NULL DEFAULT 3"),
    ("error_class", "TEXT"),
    ("last_error", "TEXT"),
    ("next_attempt_at", "REAL"),
    # 監査修正（2026-12-04）: フェンシングと冪等キー
    ("lease_id", "TEXT"),
    ("generation", "INTEGER NOT NULL DEFAULT 0"),
    ("idempotency_key", "TEXT"),
    # 設計追補 D-20261207-1: 書き込みジョブの申告（"read" | "write"）。
    # 未申告は安全側に倒して write 扱いとする（2026-12-07 第2ラウンドで変更。
    # Q-20261207-11 duet／gemini 指摘: 未申告が read だと自己申告漏れで
    # ガードを素通りできるため）
    ("side_effect", "TEXT"),
    # 第7ラウンド 項目2: 宛先ドメイン。domain は投入時の原文、domain_key は
    # normalize_domain で正規化した直列化・承認結びつけ用のキー
    ("domain", "TEXT"),
    ("domain_key", "TEXT"),
    # 第7ラウンド 項目4（D3 本体）: 承認必須の申告と、承認の結びつけに使う
    # 内容ハッシュ（投入時に kind＋payload＋宛先から計算して固定する）
    ("requires_approval", "INTEGER NOT NULL DEFAULT 0"),
    ("content_hash", "TEXT"),
]

# 参加キット（2026-12-07 磨きラウンド）: 環境変数によるワーカー登録。
# QUEUE_WORKERS="name=kind1,kind2;name2=kind3" を WORKER_KINDS へマージし、
# WORKER_ROUTES に無い名前は pool="custom" で追加する。KIND_ORDER に
# そのワーカーが含まれない kind は順序表の末尾へ追加する（新規参加者は
# フェイルオーバーの最後尾が既定。full-ROUTES の eligible_kinds は
# KIND_ORDER に居るワーカーだけを対象とするため、この追加が無いと
# env 登録ワーカーが claim できなくなる）。未設定時は固定表のみが有効で、
# 既存の登録・順序には一切触れない（本番 env に QUEUE_WORKERS は無い）。
def _apply_env_workers():
    raw = os.environ.get("QUEUE_WORKERS", "")
    for entry in raw.split(";"):
        entry = entry.strip()
        if not entry:
            continue
        name, sep, kinds_s = entry.partition("=")
        name = name.strip()
        kinds = tuple(k.strip() for k in kinds_s.split(",") if k.strip())
        if not sep or not name or not kinds:
            print(f"QUEUE_WORKERS: ignoring malformed entry: {entry!r}",
                  file=sys.stderr)
            continue
        WORKER_KINDS[name] = kinds
        if name not in WORKER_ROUTES:
            WORKER_ROUTES[name] = {"kinds": kinds, "pool": "custom",
                                    "enabled": True}
        for kind in kinds:
            order = KIND_ORDER.setdefault(kind, [])
            if name not in order:
                order.append(name)


_apply_env_workers()

# 登録済みワーカー名の集合（C3: ROUTES の有効・無効にかかわらず未登録は拒否する）
KNOWN_WORKERS = set(WORKER_KINDS) | set(WORKER_ROUTES) | set(WORKER_ALIASES)

_HAS_V2_COLUMNS = False
_HAS_WORKERS_TABLE = False


def db():
    conn = sqlite3.connect(DB_PATH, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    return conn


def ensure_schema(conn):
    """Step 3: 列の追加と workers テーブルの新設。冪等。旧コードからは無視される。"""
    existing = {row["name"] for row in conn.execute("PRAGMA table_info(jobs)")}
    for name, decl in V2_COLUMNS:
        if name not in existing:
            conn.execute(f"ALTER TABLE jobs ADD COLUMN {name} {decl}")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS workers (
            name TEXT PRIMARY KEY,
            last_seen REAL,
            last_kind TEXT
        )
        """
    )
    # D-20261207-1: ハートビートの状態分離（working/waiting_external/waiting_human）
    wcols = {row["name"] for row in conn.execute("PRAGMA table_info(workers)")}
    if "last_state" not in wcols:
        conn.execute("ALTER TABLE workers ADD COLUMN last_state TEXT")
    # C2: 冪等キーの UNIQUE 制約（既存 DB にも冪等に追加する）
    conn.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_jobs_idempotency_key "
        "ON jobs(idempotency_key) WHERE idempotency_key IS NOT NULL"
    )
    # D-20261207-3 最小版（第3ラウンド）: requeue（承認操作）の記録。
    # (job_id, actor, reason, from_status, created_at)。復帰のたびに 1 行。
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS requeue_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            job_id INTEGER NOT NULL,
            actor TEXT,
            reason TEXT,
            from_status TEXT NOT NULL,
            created_at REAL NOT NULL
        )
        """
    )
    # 学習ループ 5（第7ラウンド）: ワーカー能力・ルーティング知識の
    # claim 台帳。有効期間つきで保持し、古い claim は削除せず無効化する
    # （invalidated_at／invalidate_reason を記録）。期限切れは未無効化でも
    # 「有効」扱いしない（読み取り側で判定する）。
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS knowledge_claims (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            subject TEXT NOT NULL,
            claim_key TEXT NOT NULL,
            claim_value TEXT NOT NULL,
            source TEXT,
            valid_from REAL NOT NULL,
            valid_until REAL,
            invalidated_at REAL,
            invalidate_reason TEXT,
            created_at REAL NOT NULL
        )
        """
    )
    # 学習ループ 2（第7ラウンド）: 繰り返しパターンからの改善案。
    # status は起案時の 'draft' のみ。自動有効化はせず、採用は承認
    # ゲート（人の判断）を通す前提。pattern_key 単位で draft の重複を
    # 防ぐ。
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS improvement_proposals (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            pattern_key TEXT NOT NULL,
            title TEXT NOT NULL,
            reason TEXT NOT NULL,
            evidence TEXT,
            status TEXT NOT NULL DEFAULT 'draft',
            created_at REAL NOT NULL
        )
        """
    )
    # 第7ラウンド 項目4（D-20261207-3 本体）: 承認の結びつけ記録。
    # 承認は「ジョブID＋宛先（domain_key）＋内容ハッシュ＋有効期限」に
    # 結びつける。取り消しは削除でなく status='revoked'＋記録を残す。
    # 承認の対象はワーカーではない（実行ワーカーが変わっても承認は
    # ジョブと内容に結びついたまま有効。内容が変わればハッシュ不一致で
    # 失効する）。
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS approvals (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            job_id INTEGER NOT NULL,
            destination TEXT,
            domain_key TEXT,
            content_hash TEXT NOT NULL,
            actor TEXT NOT NULL,
            reason TEXT,
            created_at REAL NOT NULL,
            expires_at REAL NOT NULL,
            status TEXT NOT NULL DEFAULT 'active',
            revoked_at REAL,
            revoked_by TEXT,
            revoke_reason TEXT
        )
        """
    )


def init_db():
    global _HAS_V2_COLUMNS, _HAS_WORKERS_TABLE
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    with db() as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS jobs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                kind TEXT NOT NULL,
                payload TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'queued',
                result TEXT,
                worker TEXT,
                created_at REAL NOT NULL,
                claimed_at REAL,
                finished_at REAL
            )
            """
        )
        # 監査修正はフラグによらず常時必要（lease/generation/idempotency 列と
        # workers テーブル）。列追加は冪等で、旧コードからは無視される
        ensure_schema(conn)
        cols = {row["name"] for row in conn.execute("PRAGMA table_info(jobs)")}
        _HAS_V2_COLUMNS = all(name in cols for name, _ in V2_COLUMNS)
        tables = {row["name"] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        _HAS_WORKERS_TABLE = "workers" in tables


def _percentile(values, pct):
    """最近傍ランク法の分位点。空なら None。"""
    if not values:
        return None
    s = sorted(values)
    idx = min(len(s) - 1, max(0, math.ceil(pct / 100 * len(s)) - 1))
    return s[idx]


def kind_routable(kind):
    """割り振り判定: その kind を引き受けられるワーカーが構成上存在するか。

    ROUTES 有効時、ROUTES_KINDS の対象 kind は ROUTES 表（有効な担当）だけが
    引き受け手になる（段階導入の claim 経路と一致）。対象外 kind と
    ROUTES 無効時は従来の WORKER_KINDS 表で判定する。
    """
    if ROUTES and (not ROUTES_KINDS or kind in ROUTES_KINDS):
        return any(r["enabled"] and kind in r["kinds"] for r in WORKER_ROUTES.values())
    return any(kind in kinds for kinds in WORKER_KINDS.values())


def proposal_sweep(conn):
    """D-20261207-2: 割り振り判定に失敗したジョブを提案扱い（hold）へ送る。

    引き受け手が構成上存在しない kind の queued ジョブは、どのワーカーからも
    claim されず黙って滞留するか、既定経路で意図しない実行に流れ得る。
    fail-open は「処理を止めない」ことに限る（設計追補 D-20261207-2）ため、
    既定実行には流さず hold にして人の判断（提案扱い）へ回す。
    QUEUE_PROPOSAL_GRACE_SEC で投入直後の猶予を付けられる（既定 0）。
    """
    if not (PROPOSAL_HOLD and _HAS_V2_COLUMNS):
        return
    now = time.time()
    rows = conn.execute(
        "SELECT DISTINCT kind FROM jobs WHERE status='queued' AND created_at <= ?",
        (now - PROPOSAL_GRACE_SEC,),
    ).fetchall()
    for r in rows:
        kind = r["kind"]
        if kind_routable(kind):
            continue
        conn.execute(
            "UPDATE jobs SET status='hold', error_class='proposal', "
            "last_error='routing undecidable: no eligible worker for kind (held as proposal)', "
            "finished_at=? WHERE status='queued' AND kind=? AND created_at <= ?",
            (now, kind, now - PROPOSAL_GRACE_SEC),
        )


def recycle_stale(conn):
    """③ stale claim の回収。attempts を数え、上限到達は dead へ送る。

    attempts は「実行回数」のカウンタとして failed 報告と共通で使う（B2）。
    回収は1回の UPDATE で状態・attempts・last_error を同時に確定させるため、
    並行する複数の poll が同じ claim を二重に数えることはない。
    """
    cutoff = time.time() - CLAIM_TIMEOUT
    now = time.time()
    if _HAS_V2_COLUMNS:
        guard = " AND COALESCE(side_effect, 'write') != 'write'" if WRITE_GUARD else ""
        if WRITE_GUARD:
            # D-20261207-1: 書き込みジョブは沈黙＝停止の証明にならないため、
            # stale でも自動再実行せず hold（結果照合待ち）へ送る。attempts の
            # 上限判定より優先する（結果不明であることが支配的な事情のため）
            conn.execute(
                "UPDATE jobs SET status='hold', attempts=attempts+1, "
                "error_class='transient', "
                "last_error='claim timeout (write job: outcome unknown, held for reconciliation)', "
                "finished_at=?, worker=NULL, claimed_at=NULL, lease_id=NULL, next_attempt_at=NULL "
                "WHERE status='claimed' AND claimed_at < ? AND COALESCE(side_effect, 'write') = 'write'",
                (now, cutoff),
            )
        # 上限到達（今回のタイムアウトで attempts+1 >= max_attempts）→ dead
        conn.execute(
            "UPDATE jobs SET status='dead', attempts=attempts+1, "
            "error_class='transient', last_error='claim timeout (stale claim recycled)', "
            "finished_at=?, worker=NULL, claimed_at=NULL, lease_id=NULL, next_attempt_at=NULL "
            f"WHERE status='claimed' AND claimed_at < ? AND attempts+1 >= max_attempts{guard}",
            (now, cutoff),
        )
        # 上限未満 → queued へ戻す（lease は破棄する。generation は戻さない）
        conn.execute(
            "UPDATE jobs SET status='queued', attempts=attempts+1, "
            "error_class='transient', last_error='claim timeout (stale claim recycled)', "
            "finished_at=NULL, worker=NULL, claimed_at=NULL, lease_id=NULL, next_attempt_at=NULL "
            f"WHERE status='claimed' AND claimed_at < ?{guard}",
            (cutoff,),
        )
    else:
        conn.execute(
            "UPDATE jobs SET status='queued', worker=NULL, claimed_at=NULL "
            "WHERE status='claimed' AND claimed_at < ?",
            (cutoff,),
        )
    if PRIORITY and _HAS_V2_COLUMNS:
        now = time.time()
        # 締切超過: drop は明示されたジョブだけ expired へ
        conn.execute(
            "UPDATE jobs SET status='expired', finished_at=? "
            "WHERE status='queued' AND on_expire='drop' AND deadline_at IS NOT NULL AND deadline_at < ?",
            (now, now),
        )
        # 締切超過: 既定は破棄せず急ぎへ昇格（D1）
        conn.execute(
            "UPDATE jobs SET priority=1 "
            "WHERE status='queued' AND on_expire='escalate' AND deadline_at IS NOT NULL AND deadline_at < ? AND priority=0",
            (now,),
        )
    proposal_sweep(conn)
    if LEARNING:
        learning_sweep(conn)


# ---------------- 学習ループ（第7ラウンド） ----------------

def failure_cause_stats(conn):
    """学習ループ 1: 失敗・停滞を原因（error_class）単位で集計する。
    failed／dead と hold を分けて数える。error_class が無い行は
    'unclassified' とする。読み取り専用。"""
    out = {"failed_dead": {}, "hold": {}}
    for r in conn.execute(
        "SELECT COALESCE(error_class, 'unclassified') AS c, COUNT(*) AS n "
        "FROM jobs WHERE status IN ('failed', 'dead') GROUP BY c"
    ):
        out["failed_dead"][r["c"]] = r["n"]
    for r in conn.execute(
        "SELECT COALESCE(error_class, 'unclassified') AS c, COUNT(*) AS n "
        "FROM jobs WHERE status='hold' GROUP BY c"
    ):
        out["hold"][r["c"]] = r["n"]
    return out


def _insert_proposal_if_new(conn, pattern_key, title, reason, evidence, now):
    row = conn.execute(
        "SELECT id FROM improvement_proposals WHERE pattern_key=? AND status='draft'",
        (pattern_key,),
    ).fetchone()
    if row is not None:
        return []
    cur = conn.execute(
        "INSERT INTO improvement_proposals (pattern_key, title, reason, evidence, status, created_at) "
        "VALUES (?, ?, ?, ?, 'draft', ?)",
        (pattern_key, title, reason, json.dumps(evidence, ensure_ascii=False), now),
    )
    return [cur.lastrowid]


def draft_improvement_proposals(conn, now):
    """学習ループ 2: 繰り返しパターンから改善案を起案する（draft のみ）。
    自動有効化は一切しない。起案ルールは決定的な2つに限る:
    (a) 同一原因の failed／dead が閾値以上 → 割り振り見直しの検討案
    (b) 有効期限切れの claim → 再測定の起案（学習ループ 5 との接続）"""
    drafted = []
    stats = failure_cause_stats(conn)
    for cause, n in sorted(stats["failed_dead"].items()):
        if n >= LEARNING_CAUSE_THRESHOLD:
            drafted += _insert_proposal_if_new(
                conn,
                f"failure_cause:{cause}",
                f"失敗原因 '{cause}' が {n} 件に蓄積。割り振り／割当の見直しを検討する",
                f"failed／dead の原因別集計で '{cause}' が {n} 件（閾値 {LEARNING_CAUSE_THRESHOLD} 件以上）",
                {"cause": cause, "count": n},
                now,
            )
    for r in conn.execute(
        "SELECT id, subject, claim_key FROM knowledge_claims "
        "WHERE invalidated_at IS NULL AND valid_until IS NOT NULL AND valid_until < ?",
        (now,),
    ):
        drafted += _insert_proposal_if_new(
            conn,
            f"claim_expired:{r['id']}",
            f"claim #{r['id']}（{r['subject']}／{r['claim_key']}）が有効期限切れ。再測定を起案する",
            "有効期間を過ぎた知識は古い可能性があるため、再測定して claim を更新する",
            {"claim_id": r["id"]},
            now,
        )
    return drafted


_LEARNING_LAST_SWEEP = 0.0


def learning_sweep(conn):
    """claim 経路から間引いて起案を回す（既定 300 秒間隔）。"""
    global _LEARNING_LAST_SWEEP
    now = time.time()
    if now - _LEARNING_LAST_SWEEP < LEARNING_SWEEP_INTERVAL_SEC:
        return []
    _LEARNING_LAST_SWEEP = now
    return draft_improvement_proposals(conn, now)


# ---------------- payload 検証（Step 1〜2） ----------------

def _is_nonempty_str(v):
    return isinstance(v, str) and len(v) > 0


def validate_payload(kind, payload):
    """契約違反の一覧 [(field, message), ...] を返す。空なら合格。"""
    problems = []
    if not isinstance(payload, dict):
        return [("payload", "payload (object) is required")]
    if kind == "generate":
        if not _is_nonempty_str(payload.get("prompt")):
            problems.append(("prompt", "payload.prompt (non-empty string) is required"))
    elif kind == "classify":
        if not _is_nonempty_str(payload.get("text")):
            problems.append(("text", "payload.text (non-empty string) is required"))
        labels = payload.get("labels")
        if not (isinstance(labels, list) and len(labels) > 0 and all(isinstance(x, str) and x for x in labels)):
            problems.append(("labels", "payload.labels (non-empty array of strings) is required"))
    elif kind == "summary":
        if not _is_nonempty_str(payload.get("text")):
            problems.append(("text", "payload.text (non-empty string) is required"))
    elif kind == "review":
        if not _is_nonempty_str(payload.get("text")):
            problems.append(("text", "payload.text (non-empty string) is required"))
        for opt in ("focus", "instruction"):
            if opt in payload and not isinstance(payload[opt], str):
                problems.append((opt, f"payload.{opt} (string) is required if present"))
    elif kind == "consult":
        # consult（2026-12-07 追加）: text 必須。本番の consult ジョブは
        # 全件 {"text": ...} 形式（worker-h／worker-k が処理）。
        # validator 未登録だったため warn ログに unknown kind として
        # 記録され続け、Step 2（enforce 化）の前提を塞いでいた。
        if not _is_nonempty_str(payload.get("text")):
            problems.append(("text", "payload.text (non-empty string) is required"))
    elif kind == "echo":
        # echo（参加キットのサンプル kind）: text 必須。受け取った text を
        # そのまま返すだけの最小 kind で、ワーカー参加の動作確認に使う。
        if not _is_nonempty_str(payload.get("text")):
            problems.append(("text", "payload.text (non-empty string) is required"))
    else:
        problems.append(("kind", f"unknown kind: {kind}"))
    return problems


def effective_side_effect(data):
    """投入時の side_effect を確定する。

    明示された "read"／"write" はそのまま。未申告・不正値は、
    QUEUE_WRITE_GUARD 有効時は安全側の "write"、無効時は従来どおり
    None（= 列は NULL。ガード無効時は回収挙動に影響しない）。
    """
    se = data.get("side_effect")
    if se in ("read", "write"):
        return se
    return "write" if WRITE_GUARD else None


def row_is_write(side_effect_value):
    """保存済みジョブ行が「書き込み」かどうか。判定は recycle_stale の
    ガード式と同一（WRITE_GUARD 有効時の未申告 NULL は安全側で write）。
    書き込みレーン（項目2）と承認の観察（項目4 warn）で共通に使う。"""
    if side_effect_value == "write":
        return True
    return bool(WRITE_GUARD and side_effect_value is None)


_DOMAIN_OK = re.compile(r"^[a-z0-9][a-z0-9._\-/]*$")


def normalize_domain(raw):
    """第7ラウンド 項目2（D-20261207-1）: 宛先の表記ゆれを同一ドメイン
    キーへ正規化する。

    例（全て同じキー "github.com/dgtlchika/tsunagu" になる）:
      "https://github.com/DgtlChika/Tsunagu"
      "git@github.com:dgtlchika/tsunagu.git"
      "github.com/dgtlchika/tsunagu/"
    "@Dgtl_Chika" は "dgtl_chika"、"https://www.example.com/blog/" は
    "example.com/blog"。
    正規化できない（空・空白のみ・使用できない文字を含む）場合は None。
    None の宛先は書き込みレーンに入れない（QUEUE_WRITE_LANE=enforce 時は
    claim 対象から外れる）。
    """
    if not isinstance(raw, str):
        return None
    s = raw.strip().lower()
    if not s:
        return None
    s = re.sub(r"^[a-z][a-z0-9+.\-]*://", "", s)
    if s.startswith("git@"):
        s = s[4:].replace(":", "/", 1)
    if s.startswith("www."):
        s = s[4:]
    s = s.rstrip("/")
    if s.endswith(".git"):
        s = s[:-4].rstrip("/")
    parts = [seg.lstrip("@") for seg in s.split("/")]
    s = "/".join(seg for seg in parts if seg)
    if not s or not _DOMAIN_OK.match(s):
        return None
    return s


def job_content_hash(kind, payload, domain_key):
    """第7ラウンド 項目4（D-20261207-3）: 承認の結びつけに使う内容
    ハッシュ。kind＋payload＋宛先（正規化ドメインキー）の canonical JSON
    の sha256。投入時に計算して jobs.content_hash へ固定し、承認の作成時
    と claim 時の照合に使う（内容が変わればハッシュが変わり、旧い承認は
    一致しなくなる）。"""
    canon = json.dumps(
        {"kind": kind, "payload": payload, "destination": domain_key},
        ensure_ascii=False, sort_keys=True, separators=(",", ":"),
    )
    return hashlib.sha256(canon.encode("utf-8")).hexdigest()


def validate_top_level(data):
    """POST /jobs のトップレベル任意項目の型検証。違反一覧を返す。"""
    problems = []
    if "priority" in data and data["priority"] not in (0, 1):
        problems.append(("priority", "priority must be 0 or 1"))
    if "deadline_at" in data and data["deadline_at"] is not None:
        v = data["deadline_at"]
        if not isinstance(v, (int, float)) or isinstance(v, bool) or v <= 0:
            problems.append(("deadline_at", "deadline_at must be a positive number"))
    if "on_expire" in data and data["on_expire"] not in ("escalate", "drop"):
        problems.append(("on_expire", "on_expire must be 'escalate' or 'drop'"))
    if "max_attempts" in data:
        v = data["max_attempts"]
        if not isinstance(v, int) or isinstance(v, bool) or not (1 <= v <= 5):
            problems.append(("max_attempts", "max_attempts must be an integer between 1 and 5"))
    if "side_effect" in data and data["side_effect"] not in ("read", "write"):
        problems.append(("side_effect", "side_effect must be 'read' or 'write'"))
    if "domain" in data and data["domain"] is not None:
        v = data["domain"]
        if not isinstance(v, str) or len(v) > 200:
            problems.append(("domain", "domain must be a string of at most 200 characters"))
    if "requires_approval" in data and not isinstance(data["requires_approval"], bool):
        problems.append(("requires_approval", "requires_approval must be a boolean"))
    return problems


def log_validation_warning(kind, problems, payload):
    rec = {
        "ts": time.time(), "kind": kind,
        "errors": [msg for _, msg in problems],
        "missing": [f for f, _ in problems],
        "payload_keys": sorted(payload.keys()) if isinstance(payload, dict) else None,
    }
    line = json.dumps(rec, ensure_ascii=False)
    print(f"VALIDATION_WARN {line}", file=sys.stderr, flush=True)
    try:
        with open(VALIDATION_LOG, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except OSError:
        pass


# ---------------- 失敗分類（Step 4） ----------------

PERMANENT_PHRASES = ("is required", "invalid", "unauthorized", "unsupported", "forbidden", "not found")
TRANSIENT_PHRASES = ("connection", "timed out", "timeout", "temporarily", "overloaded", "rate limit")
# C4: 数字コードは前後に数字が続かない場合だけ一致させる（"1500 tokens" の
# "500" や "1111" の "111" を誤判定しない）。部分一致の数字判定は廃止した
_PERMANENT_CODES = re.compile(r"(?<!\d)(401|403|404|400)(?!\d)")
_TRANSIENT_CODES = re.compile(r"(?<!\d)(429|500|502|503|504|10061|111)(?!\d)")


def classify_error(text, result=None):
    """C4: 判定根拠が明確な分類。

    優先順位: 1) result の構造化フィールド（http_status/status_code/code が
    数値ならそれで判定） 2) 明示フレーズ 3) 単語境界つきの数字コード。
    本文中の数字だけでは判定しない。
    """
    if isinstance(result, dict):
        for key in ("http_status", "status_code", "code"):
            v = result.get(key)
            if isinstance(v, int) and not isinstance(v, bool):
                if v in (400, 401, 403, 404, 422):
                    return "permanent"
                if v == 429 or 500 <= v <= 599:
                    return "transient"
    t = (text or "").lower()
    if any(k in t for k in PERMANENT_PHRASES):
        return "permanent"
    if _PERMANENT_CODES.search(t):
        return "permanent"
    if any(k in t for k in TRANSIENT_PHRASES):
        return "transient"
    if _TRANSIENT_CODES.search(t):
        return "transient"
    return "unknown"


def extract_error_text(result):
    if isinstance(result, dict):
        for key in ("error", "message", "detail"):
            if result.get(key):
                return str(result[key])
        return json.dumps(result, ensure_ascii=False)
    if result is None:
        return ""
    return str(result)


# ---------------- クォータ連動（Step 8） ----------------

def load_quota():
    """スナップショットを読む。無い・古い（6時間超）場合は None（ルール無効）。"""
    if not QUOTA:
        return None
    try:
        with open(QUOTA_SNAPSHOT, encoding="utf-8") as f:
            snap = json.load(f)
        if time.time() - float(snap.get("updated_at", 0)) > QUOTA_STALE_SEC:
            return None
        return snap
    except Exception:
        return None


def groq_blocked(snap):
    if not snap:
        return False
    g = snap.get("groq") or {}
    used, limit = g.get("daily_used"), g.get("daily_limit", GROQ_DAILY_LIMIT_DEFAULT)
    return isinstance(used, (int, float)) and isinstance(limit, (int, float)) and limit > 0 and used >= 0.9 * limit


def quota_snapshot_status():
    """Step 8 第1段（第4ラウンド）: quota_snapshot.json の鮮度だけを観察する。

    QUEUE_QUOTA の on／off に関わらず読み、/metrics で公開する。
    無い・壊れている・6時間超の古さなら fresh=False。ルールへの適用は
    load_quota() 側の既存の fail-open（QUOTA 有効時でも古ければ無効）が担い、
    ここでは判定だけを行う。欠損・鮮度切れがあっても受理挙動は変わらない。
    """
    try:
        with open(QUOTA_SNAPSHOT, encoding="utf-8") as f:
            snap = json.load(f)
        updated = float(snap.get("updated_at", 0))
    except Exception:
        return {"present": False, "age_sec": None, "fresh": False, "updated_at": None}
    age = max(0.0, time.time() - updated)
    return {"present": True, "age_sec": age, "fresh": age <= QUOTA_STALE_SEC,
            "updated_at": updated}


# ROUTES 表に無いワーカーの pool 補完（第3ラウンド）
WORKER_POOL_OVERRIDES = {"worker-k": "claude"}


def worker_pool(name):
    """ワーカーの pool 属性を返す。WORKER_ROUTES の pool が正で、ROUTES 表に
    無いワーカーは WORKER_POOL_OVERRIDES で補う。どちらにも無ければ None。"""
    name = canonical_worker(name)
    route = WORKER_ROUTES.get(name)
    if route is not None:
        return route.get("pool")
    return WORKER_POOL_OVERRIDES.get(name)


def q2_targets():
    """Q2 の対象（pool='claude'）が順序表に現れる (kind, worker) の一覧。

    使用率の計測単位は pool 全体（スナップショットの claude.usage_pct は
    アカウント枠全体の使用率）で、対象は個体名ではなく pool で判定する
    （第3ラウンドの一般化。旧実装は名前 "worker-l" のハードコードで、
    本番登録に同名が無く不発だった）。
    """
    out = []
    for kind, order in KIND_ORDER.items():
        for w in order:
            if worker_pool(w) == "claude":
                out.append((kind, w))
    return out


def q2_inert_warning():
    """Q2 が「黙って無効」になる状態なら警告文を返す。問題なければ None。

    起動時（QUEUE_QUOTA 有効時）に呼び、対象 0 件をログで検知できるように
    する（Q-20261207-12 duet の条件）。
    """
    if not q2_targets():
        return ("QUEUE_Q2_WARN: no pool='claude' worker appears in KIND_ORDER; "
                "Q2 (Claude usage ordering) is inert")
    return None


def effective_order(kind, snap):
    """KIND_ORDER に Q2（Claude の進み具合）を適用した順序を返す。

    Q2 の対象は pool='claude' のワーカー全員（個体名に依存しない）。
    使用率が 80% 超なら対象を後ろへ（次のワーカーと入れ替え）、
    それ以下でリセットが 6 時間以内なら対象を先頭へ寄せる。
    """
    order = [w for w in KIND_ORDER.get(kind, []) if WORKER_ROUTES.get(w, {}).get("enabled")]
    if snap:
        c = snap.get("claude") or {}
        pct = c.get("usage_pct")
        if isinstance(pct, (int, float)):
            targets = [w for w in order if worker_pool(w) == "claude"]
            if pct > 80:
                for w in targets:
                    i = order.index(w)
                    if i < len(order) - 1:
                        order[i], order[i + 1] = order[i + 1], order[i]
            else:
                reset_at = c.get("reset_at")
                if isinstance(reset_at, (int, float)) and 0 <= reset_at - time.time() <= 6 * 3600:
                    for w in targets:
                        order.remove(w)
                        order.insert(0, w)
    return order


# ---------------- ルーティング（Step 7） ----------------

def canonical_worker(name):
    return WORKER_ALIASES.get(name, name)


def touch_worker(conn, name, kind=None):
    if not _HAS_WORKERS_TABLE or not name:
        return
    conn.execute(
        "INSERT INTO workers (name, last_seen, last_kind) VALUES (?, ?, ?) "
        "ON CONFLICT(name) DO UPDATE SET last_seen=excluded.last_seen, "
        "last_kind=COALESCE(excluded.last_kind, workers.last_kind)",
        (name, time.time(), kind),
    )


def eligible_kinds(conn, worker, snap):
    """ROUTES モードでこのワーカーが claim できる kind の一覧を返す。"""
    route = WORKER_ROUTES[worker]
    last_seen = {}
    if _HAS_WORKERS_TABLE:
        last_seen = {r["name"]: r["last_seen"] for r in conn.execute("SELECT name, last_seen FROM workers")}
    now = time.time()
    out = []
    for kind in route["kinds"]:
        order = effective_order(kind, snap)
        if worker not in order:
            continue
        ok = True
        for ahead in order[: order.index(worker)]:
            if groq_blocked(snap) and ahead == "worker-e":
                continue
            seen = last_seen.get(ahead)
            if seen is not None and now - seen < FAILOVER_STALE_SEC:
                ok = False
                break
        if ok and not (worker == "worker-e" and groq_blocked(snap)):
            out.append(kind)
    return out


# ---------------- HTTP ハンドラ ----------------

class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):  # アクセスログにトークンは残らない（ヘッダは出力されない）
        pass

    def _send(self, code, obj=None):
        body = b"" if obj is None else json.dumps(obj, ensure_ascii=False).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if body:
            self.wfile.write(body)

    def _auth_ok(self):
        return bool(TOKEN) and self.headers.get("Authorization") == f"Bearer {TOKEN}"

    def _body(self):
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length else b"{}"
        return json.loads(raw.decode("utf-8"))

    # ---- GET ----
    def do_GET(self):
        if urlparse(self.path).path == "/health":
            return self._health()
        if not self._auth_ok():
            return self._send(401, {"error": "unauthorized"})
        parsed = urlparse(self.path)
        if parsed.path == "/jobs/next":
            return self._claim(parsed)
        if parsed.path == "/metrics":
            return self._metrics()
        if parsed.path == "/knowledge/claims":
            return self._list_claims(parsed)
        if parsed.path == "/learning/proposals":
            return self._list_proposals(parsed)
        if parsed.path == "/approvals":
            return self._list_approvals(parsed)
        if parsed.path == "/jobs" and RETRY:
            return self._list_by_status(parsed)
        if parsed.path.startswith("/jobs/") and parsed.path.endswith("/shadow"):
            return self._shadow(parsed.path.split("/")[2])
        if parsed.path.startswith("/jobs/"):
            job_id = parsed.path.split("/")[2]
            with db() as conn:
                row = conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
                if row is None:
                    return self._send(404, {"error": "not found"})
                out = dict(row)
                out["payload"] = json.loads(out["payload"])
                if out["result"]:
                    try:
                        out["result"] = json.loads(out["result"])
                    except json.JSONDecodeError:
                        pass
                return self._send(200, out)
        return self._send(404, {"error": "not found"})

    def _health(self):
        """④ 実状態を返す。DB を読めなければ正常とは返さない（503）。"""
        try:
            now = time.time()
            with db() as conn:
                counts = {
                    r["status"]: r["n"]
                    for r in conn.execute("SELECT status, COUNT(*) AS n FROM jobs GROUP BY status")
                }
                oldest = conn.execute(
                    "SELECT MIN(created_at) AS m FROM jobs WHERE status='queued'"
                ).fetchone()["m"]
                claimable = conn.execute(
                    "SELECT COUNT(*) AS n FROM jobs WHERE status='queued' "
                    "AND (next_attempt_at IS NULL OR next_attempt_at <= ?)",
                    (now,),
                ).fetchone()["n"] if _HAS_V2_COLUMNS else counts.get("queued", 0)
                stale = conn.execute(
                    "SELECT COUNT(*) AS n FROM jobs WHERE status='claimed' AND claimed_at < ?",
                    (now - CLAIM_TIMEOUT,),
                ).fetchone()["n"]
            age = None if oldest is None else max(0.0, now - float(oldest))
            return self._send(200, {
                "ok": True,
                "db": True,
                "counts": counts,
                "queued": counts.get("queued", 0),
                "claimed": counts.get("claimed", 0),
                "oldest_queued_age_sec": age,
                "claimable": claimable,
                "stale_claimed": stale,
            })
        except Exception as e:
            return self._send(503, {"ok": False, "db": False, "error": str(e)})

    def _metrics(self):
        """D-20261207-5: 種別ごとの計測。読み取り専用で、受理挙動には影響しない。

        待ち時間 = claimed_at - created_at（claim 済みのジョブで集計）、
        処理時間 = finished_at - claimed_at（完了したジョブで集計）、
        失敗率 = (failed + dead) / (done + failed + dead)、
        締切遵守率 = 締切つきで完了したジョブのうち finished_at <= deadline_at
        の割合。待ち時間は平均に加えて P50／P95（分位点）も返す。
        トップレベルに hold（結果照合待ち・提案扱い）の合計と最古の経過秒数を
        含める（滞留の見える化。queue-stall-watch 等の外部監視からも拾える）。

        定義の詳細（第3ラウンドで明記。応答の definitions と同一内容）:
        - 待ち時間は hold 中の時間を含む。hold を経たジョブは再 claim 時の
          claimed_at で測るため、created_at から再 claim までの全時間が
          入る。集計対象は claimed_at が記録されたジョブのみで、hold 中・
          queued のジョブは含まない。
        - 締切遵守率の母数は、deadline_at と finished_at の両方があり
          status が done／failed／dead のジョブ。hold 中のジョブは母数に
          入らない（hold 時点で finished_at が仮に記録されても status で
          除外される）。完了したジョブは finished_at で判定するため、
          hold で止まっていた時間も遵守判定に影響する（締切は絶対時刻）。
        """
        try:
            now = time.time()
            with db() as conn:
                cause_stats = failure_cause_stats(conn)
                kinds = {}
                for r in conn.execute(
                    "SELECT kind, status, COUNT(*) AS n FROM jobs GROUP BY kind, status"
                ):
                    k = kinds.setdefault(r["kind"], {"counts": {}})
                    k["counts"][r["status"]] = r["n"]
                for r in conn.execute(
                    "SELECT kind, AVG(claimed_at - created_at) AS w, COUNT(*) AS n "
                    "FROM jobs WHERE claimed_at IS NOT NULL GROUP BY kind"
                ):
                    kinds.setdefault(r["kind"], {"counts": {}})["avg_wait_sec"] = r["w"]
                    kinds[r["kind"]]["claimed_n"] = r["n"]
                waits = {}
                for r in conn.execute(
                    "SELECT kind, claimed_at - created_at AS w FROM jobs "
                    "WHERE claimed_at IS NOT NULL"
                ):
                    waits.setdefault(r["kind"], []).append(r["w"])
                for kind, values in waits.items():
                    k = kinds.setdefault(kind, {"counts": {}})
                    k["wait_p50_sec"] = _percentile(values, 50)
                    k["wait_p95_sec"] = _percentile(values, 95)
                for r in conn.execute(
                    "SELECT kind, AVG(finished_at - claimed_at) AS d, COUNT(*) AS n "
                    "FROM jobs WHERE finished_at IS NOT NULL AND claimed_at IS NOT NULL "
                    "AND status IN ('done', 'failed', 'dead') GROUP BY kind"
                ):
                    kinds.setdefault(r["kind"], {"counts": {}})["avg_duration_sec"] = r["d"]
                    kinds[r["kind"]]["finished_n"] = r["n"]
                for r in conn.execute(
                    "SELECT kind, COUNT(*) AS n, "
                    "SUM(CASE WHEN finished_at <= deadline_at THEN 1 ELSE 0 END) AS met "
                    "FROM jobs WHERE deadline_at IS NOT NULL AND finished_at IS NOT NULL "
                    "AND status IN ('done', 'failed', 'dead') GROUP BY kind"
                ):
                    k = kinds.setdefault(r["kind"], {"counts": {}})
                    k["deadline_n"] = r["n"]
                    k["deadline_compliance_rate"] = (r["met"] / r["n"]) if r["n"] else None
                hold_row = conn.execute(
                    "SELECT COUNT(*) AS n, MIN(created_at) AS oldest FROM jobs "
                    "WHERE status='hold'"
                ).fetchone()
                # 第7ラウンド 項目2／4: 書き込みレーンと承認の観察値。
                # 書き込み判定は recycle_stale のガード式と同一にそろえる
                wsql = ("COALESCE(side_effect, 'write') = 'write'" if WRITE_GUARD
                        else "side_effect = 'write'")
                lane_row = conn.execute(
                    "SELECT COUNT(DISTINCT domain_key) AS domains, COUNT(*) AS jobs "
                    f"FROM jobs WHERE status='claimed' AND domain_key IS NOT NULL AND ({wsql})"
                ).fetchone()
                undomained_row = conn.execute(
                    "SELECT COUNT(*) AS n FROM jobs WHERE status='queued' "
                    f"AND domain_key IS NULL AND ({wsql})"
                ).fetchone()
                appr_rows = {
                    r["status"]: r["n"]
                    for r in conn.execute(
                        "SELECT status, COUNT(*) AS n FROM approvals GROUP BY status")
                }
                appr_expired = conn.execute(
                    "SELECT COUNT(*) AS n FROM approvals WHERE status='active' "
                    "AND expires_at <= ?", (now,),
                ).fetchone()["n"]
                awaiting_row = conn.execute(
                    "SELECT COUNT(*) AS n FROM jobs j WHERE j.status='queued' "
                    "AND COALESCE(j.requires_approval, 0) = 1 AND NOT EXISTS ("
                    "SELECT 1 FROM approvals a WHERE a.job_id = j.id "
                    "AND a.status='active' AND a.expires_at > ? "
                    "AND a.content_hash = j.content_hash)",
                    (now,),
                ).fetchone()
            for k in kinds.values():
                c = k["counts"]
                finished = c.get("done", 0) + c.get("failed", 0) + c.get("dead", 0)
                k["failure_rate"] = (
                    (c.get("failed", 0) + c.get("dead", 0)) / finished if finished else None
                )
            hold = {
                "count": hold_row["n"],
                "oldest_age_sec": (
                    None if hold_row["oldest"] is None
                    else max(0.0, now - float(hold_row["oldest"]))
                ),
            }
            counters = _read_counters()
            # 指標の定義（第3ラウンドで明記。第4ラウンドで hold／quota を追加）。
            # /metrics の数値の読み方を応答自体に残し、定義の食い違いを防ぐ。
            definitions = {
                # 第3ラウンドの5キー（本番の英語版を正とする。再構成版の日本語
                # 文言から差し戻し）。第4ラウンドで3キーを追加。
                "wait_sec": "claimed_at - created_at; includes time spent in hold "
                            "(a job re-claimed after hold is measured at its re-claim); "
                            "only jobs with claimed_at recorded are counted",
                "duration_sec": "finished_at - claimed_at; only done/failed/dead jobs",
                "failure_rate": "(failed + dead) / (done + failed + dead)",
                "deadline_compliance_rate": "share of jobs with deadline_at and "
                            "finished_at set and status in (done, failed, dead) whose "
                            "finished_at <= deadline_at; jobs currently in hold are "
                            "excluded from the denominator; time spent in hold counts "
                            "against compliance once the job finishes (deadline is absolute)",
                "hold_oldest_age_sec": "now - MIN(created_at) over jobs in hold",
                "hold_compliance_note": "hold 中のジョブは締切遵守率の母数に"
                    "入らないため、hold を放置しても遵守率は悪化しない。遵守率は"
                    "hold.count／hold.oldest_age_sec とセットで見ること",
                "hold_alert": f"最古 hold が {HOLD_ALERT_AGE_SEC} 秒超、または "
                    f"hold 件数が {HOLD_ALERT_COUNT} 件以上で stall-watch が報告する。"
                    f"最古 hold の経過が続く限り、最終通知から "
                    f"{HOLD_ALERT_RENOTIFY_SEC} 秒（24時間）ごとに再通知する",
                "enforce_criterion": "フェンシング／冪等の enforce 切替条件は"
                    "カウンタの絶対値ではなく「直近24時間の増分が 0（プローブ"
                    "提出分を除く）」であること。カウンタはサーバー起動からの"
                    "累計で、観察開始時刻は fencing.since／idempotency.since"
                    "（epoch 秒）を参照する",
                "failure_causes": "学習ループ 1（第7ラウンド）: failed／dead と "
                    "hold を error_class（原因）単位で集計したもの。error_class "
                    "が無い行は 'unclassified'。改善案の起案（QUEUE_LEARNING）の "
                    "材料になる",
                "quota_snapshot_freshness": "quota_snapshot.json の鮮度。6時間超で "
                    "stale（QUEUE_QUOTA 有効時はルール無効＝fail-open）。"
                    "QUEUE_QUOTA が off の間は観察のみ",
                "write_lane": "第7ラウンド 項目2（D-20261207-1）: 書き込み "
                    "レーンのドメイン直列化。occupied_domains は現在 claimed な "
                    "書き込みジョブが占有している正規化ドメインの数、"
                    "undomained_write_queued は宛先を正規化できず queued の "
                    "ままの書き込みジョブの数（enforce 時は claim されない）。"
                    "conflicts_warn_count は warn 段階で観察した同一ドメイン "
                    "競合の累計（サーバー起動から）。占有は claimed の間だけ"
                    "であり、queued（承認待ちを含む）はレーンを占有しない",
                "approvals": "第7ラウンド 項目4（D-20261207-3）: 承認は "
                    "ジョブID＋宛先（domain_key）＋内容ハッシュ＋有効期限に "
                    "結びつく。awaiting は queued の承認必須ジョブのうち "
                    "有効な承認が無いものの数。missing_warn_count は warn "
                    "段階で承認なしに claim された件数の累計（サーバー起動"
                    "から）。承認は実行ワーカーには結びつかない",
            }
            return self._send(200, {
                "ok": True, "generated_at": now, "kinds": kinds, "hold": hold,
                "failure_causes": cause_stats,
                "definitions": definitions,
                "quota_snapshot": quota_snapshot_status(),
                "fencing": {"mode": FENCING,
                            "legacy_result_count": counters["fencing_legacy_results"],
                            "since": _COUNTERS_SINCE},
                "idempotency": {"mode": IDEMPOTENCY,
                                "missing_key_warn_count": counters["idempotency_missing_keys"],
                                "since": _COUNTERS_SINCE},
                "write_lane": {"mode": WRITE_LANE,
                               "occupied_domains": lane_row["domains"],
                               "occupied_jobs": lane_row["jobs"],
                               "undomained_write_queued": undomained_row["n"],
                               "conflicts_warn_count": counters["write_lane_conflicts"],
                               "since": _COUNTERS_SINCE},
                "approvals": {"mode": APPROVAL,
                              "active": appr_rows.get("active", 0) - appr_expired,
                              "expired": appr_expired,
                              "revoked": appr_rows.get("revoked", 0),
                              "awaiting": awaiting_row["n"],
                              "missing_warn_count": counters["approval_missing"],
                              "since": _COUNTERS_SINCE},
            })
        except Exception as e:
            return self._send(503, {"ok": False, "error": str(e)})

    def _list_by_status(self, parsed):
        qs = parse_qs(parsed.query)
        status = (qs.get("status") or [""])[0]
        if status not in ("queued", "claimed", "done", "failed", "dead", "expired", "hold"):
            return self._send(400, {"error": "status is invalid"})
        try:
            limit = min(int((qs.get("limit") or [100])[0]), 1000)
        except ValueError:
            return self._send(400, {"error": "limit is invalid"})
        with db() as conn:
            rows = conn.execute(
                "SELECT * FROM jobs WHERE status=? ORDER BY id DESC LIMIT ?", (status, limit)
            ).fetchall()
            out = []
            for r in rows:
                d = dict(r)
                try:
                    d["payload"] = json.loads(d["payload"])
                except json.JSONDecodeError:
                    pass
                if d["result"]:
                    try:
                        d["result"] = json.loads(d["result"])
                    except json.JSONDecodeError:
                        pass
                out.append(d)
            return self._send(200, {"jobs": out})

    def _claim(self, parsed):
        qs = parse_qs(parsed.query)
        worker_raw = (qs.get("worker") or ["unknown"])[0]
        worker_canon = canonical_worker(worker_raw)
        # C3: ROUTES の有効・無効にかかわらず未登録ワーカー（unknown を含む）は拒否
        if worker_raw not in KNOWN_WORKERS and worker_canon not in KNOWN_WORKERS:
            return self._send(403, {"error": "worker not registered"})
        # ROUTES 無効時は従来どおり投入時の名前を保持者名とする（別名の種類制限も
        # 旧名の表を優先する。正規化で種類制限が広がる回帰を避けるため）
        worker = worker_canon if ROUTES else worker_raw
        partial_routes = ROUTES and bool(ROUTES_KINDS)
        if ROUTES and not partial_routes:
            route = WORKER_ROUTES.get(worker)
            if route is None:
                return self._send(403, {"error": "worker not registered"})
            if not route["enabled"]:
                return self._send(403, {"error": "worker disabled"})
        snap = load_quota()
        claimed = None
        with db() as conn:
            recycle_stale(conn)
            touch_worker(conn, worker)
            if ROUTES and not partial_routes:
                kinds = eligible_kinds(conn, worker, snap)
            elif ROUTES and partial_routes:
                # 段階導入: ROUTES_KINDS の kind は ROUTES の割り当てから、
                # それ以外の kind は従来の WORKER_KINDS から集める
                kinds = []
                route = WORKER_ROUTES.get(worker)
                if route is not None and route["enabled"]:
                    kinds += [k for k in eligible_kinds(conn, worker, snap)
                              if k in ROUTES_KINDS]
                legacy = WORKER_KINDS.get(worker_raw)
                if legacy is None:
                    legacy = WORKER_KINDS.get(worker_canon)
                if legacy:
                    kinds += [k for k in legacy if k not in ROUTES_KINDS]
            else:
                kinds = WORKER_KINDS.get(worker_raw)
                if kinds is None:
                    kinds = WORKER_KINDS.get(worker_canon)
            if kinds is not None and len(kinds) == 0:
                row = None
            else:
                filters = ["status='queued'"]
                params = [worker, time.time()]
                if kinds:
                    ph = ",".join("?" * len(kinds))
                    filters.append(f"kind IN ({ph})")
                    params.extend(kinds)
                if RETRY and _HAS_V2_COLUMNS:
                    filters.append("(next_attempt_at IS NULL OR next_attempt_at <= ?)")
                    params.append(time.time())
                if WRITE_LANE == "enforce" and _HAS_V2_COLUMNS:
                    # 第7ラウンド 項目2: 書き込み候補は「正規化ドメインがあり、
                    # 同一ドメインの claimed な書き込みが他に無い」ときだけ
                    # claim できる。読み取り候補は対象外。正規化できない
                    # 宛先の書き込みはレーンに入れない（D-20261207-1）。
                    # 占有は claimed の間だけで、queued（承認待ちを含む）は
                    # レーンを占有しない（D-20261207-4）
                    cand_w = ("COALESCE(side_effect, 'write') = 'write'" if WRITE_GUARD
                              else "side_effect = 'write'")
                    occ_w = ("COALESCE(c.side_effect, 'write') = 'write'" if WRITE_GUARD
                             else "c.side_effect = 'write'")
                    filters.append(
                        f"(NOT ({cand_w}) OR (domain_key IS NOT NULL AND NOT EXISTS ("
                        "SELECT 1 FROM jobs c WHERE c.status='claimed' "
                        f"AND c.domain_key = jobs.domain_key AND ({occ_w}))))"
                    )
                if APPROVAL == "enforce" and _HAS_V2_COLUMNS:
                    # 第7ラウンド 項目4（D3 本体）: 承認必須ジョブは、有効な
                    # 承認（status='active'・期限内・内容ハッシュ一致）が
                    # 記録されているときだけ claim できる。承認待ちのジョブは
                    # queued のまま残り、書き込みレーンも占有しない
                    # （D-20261207-4 の二段階構成：承認が確定してから順番に入る）
                    filters.append(
                        "(COALESCE(requires_approval, 0) = 0 OR EXISTS (SELECT 1 FROM approvals a "
                        "WHERE a.job_id = jobs.id AND a.status='active' AND a.expires_at > ? "
                        "AND a.content_hash = jobs.content_hash))"
                    )
                    params.append(time.time())
                if PRIORITY and _HAS_V2_COLUMNS:
                    now = time.time()
                    order = (
                        "CASE WHEN priority=1 THEN 0 "
                        "WHEN deadline_at IS NOT NULL AND deadline_at - ? <= 900 THEN 0 "
                        "WHEN created_at < ? THEN 0 ELSE 1 END, id"
                    )
                    params.extend([now, now - 1800])
                else:
                    order = "id"
                lease_id = uuid.uuid4().hex
                params2 = [worker, time.time(), lease_id] + params[2:]
                returning = "id, kind, payload, generation, lease_id"
                if _HAS_V2_COLUMNS:
                    returning += ", side_effect, domain_key, requires_approval, content_hash"
                row = conn.execute(
                    "UPDATE jobs SET status='claimed', worker=?, claimed_at=?, lease_id=?, "
                    "generation=generation+1 "
                    f"WHERE id = (SELECT id FROM jobs WHERE {' AND '.join(filters)} ORDER BY {order} LIMIT 1) "
                    f"RETURNING {returning}",
                    params2,
                ).fetchone()
                if row is not None and _HAS_V2_COLUMNS:
                    # warn 段階の観察（claim は止めない。件数は /metrics で公開）
                    if (WRITE_LANE == "warn" and row["domain_key"]
                            and row_is_write(row["side_effect"])):
                        occ_w = ("COALESCE(c.side_effect, 'write') = 'write'" if WRITE_GUARD
                                 else "c.side_effect = 'write'")
                        n = conn.execute(
                            "SELECT COUNT(*) AS n FROM jobs c WHERE c.status='claimed' "
                            f"AND c.id != ? AND c.domain_key = ? AND ({occ_w})",
                            (row["id"], row["domain_key"]),
                        ).fetchone()["n"]
                        if n > 0:
                            _bump_counter("write_lane_conflicts")
                            print(f"WRITE_LANE_WARN domain {row['domain_key']} already has "
                                  f"{n} claimed write job(s); job {row['id']} claimed anyway (warn)",
                                  file=sys.stderr, flush=True)
                    if APPROVAL == "warn" and row["requires_approval"]:
                        ok = conn.execute(
                            "SELECT 1 FROM approvals WHERE job_id=? AND status='active' "
                            "AND expires_at > ? AND content_hash = ?",
                            (row["id"], time.time(), row["content_hash"]),
                        ).fetchone()
                        if ok is None:
                            _bump_counter("approval_missing")
                            print(f"APPROVAL_WARN job {row['id']} claimed without a valid "
                                  "approval (warn)", file=sys.stderr, flush=True)
            if row is not None:
                claimed = {
                    "id": row["id"], "kind": row["kind"],
                    "payload": json.loads(row["payload"]),
                    # B1: リースIDと世代番号を応答に含める（result/heartbeat で照合する）
                    "worker": worker, "lease_id": row["lease_id"],
                    "generation": row["generation"],
                }
                touch_worker(conn, worker, row["kind"])
        # コミット（with の終了）後にレスポンスを返す。二重クレーム防止のため
        if claimed is None:
            return self._send(204)
        return self._send(200, claimed)

    # ---- POST ----
    def do_POST(self):
        parsed = urlparse(self.path)
        is_requeue = parsed.path.startswith("/jobs/") and parsed.path.endswith("/requeue")
        # 学習ループの書き込み系（claim 台帳の登録・無効化、起案の手動実行）
        # も承認操作なので、requeue と同じく管理者トークンで門前を通し、
        # 専用かどうかは各ハンドラで判定する。
        is_approve = parsed.path.startswith("/jobs/") and parsed.path.endswith("/approve")
        is_revoke = parsed.path.startswith("/approvals/") and parsed.path.endswith("/revoke")
        is_admin_path = (is_requeue or is_approve or is_revoke
                         or parsed.path.startswith("/knowledge/")
                         or parsed.path == "/learning/draft")
        # 第4ラウンド (1a): requeue は管理者トークンでも通す。門前で作業用
        # トークンだけを認めると、管理者トークンが _requeue まで届かない。
        # 管理者専用かどうかは _requeue 側で判定する。
        admin_ok = bool(ADMIN_TOKEN) and self.headers.get("Authorization") == f"Bearer {ADMIN_TOKEN}"
        if not self._auth_ok() and not (is_admin_path and admin_ok):
            return self._send(401, {"error": "unauthorized"})
        if parsed.path == "/jobs":
            return self._submit()
        if parsed.path.startswith("/jobs/") and parsed.path.endswith("/result"):
            return self._result(parsed.path.split("/")[2])
        if parsed.path.startswith("/jobs/") and parsed.path.endswith("/outcome"):
            return self._outcome(parsed.path.split("/")[2])
        if parsed.path.startswith("/jobs/") and parsed.path.endswith("/heartbeat"):
            return self._heartbeat(parsed.path.split("/")[2])
        if parsed.path.startswith("/jobs/") and parsed.path.endswith("/requeue"):
            return self._requeue(parsed.path.split("/")[2])
        if parsed.path.startswith("/jobs/") and parsed.path.endswith("/approve"):
            return self._approve(parsed.path.split("/")[2])
        if parsed.path.startswith("/approvals/") and parsed.path.endswith("/revoke"):
            return self._revoke_approval(parsed.path.split("/")[2])
        if parsed.path == "/knowledge/claims":
            return self._create_claim()
        if parsed.path.startswith("/knowledge/claims/") and parsed.path.endswith("/invalidate"):
            return self._invalidate_claim(parsed.path.split("/")[3])
        if parsed.path == "/learning/draft":
            return self._learning_draft()
        return self._send(404, {"error": "not found"})

    def _submit(self):
        data = self._body()
        kind = str(data.get("kind", "")).strip()
        if not kind:
            return self._send(400, {"error": "kind is required"})
        payload = data.get("payload", {})
        if VALIDATION != "off":
            problems = validate_payload(kind, payload) + validate_top_level(data)
            if problems:
                if VALIDATION == "enforce":
                    return self._send(400, {
                        "error": problems[0][1],
                        "kind": kind,
                        "missing": [f for f, _ in problems],
                        "errors": [m for _, m in problems],
                    })
                log_validation_warning(kind, problems, payload)
        idem = data.get("idempotency_key")
        if idem is not None and not (isinstance(idem, str) and 0 < len(idem) <= 200):
            return self._send(400, {"error": "idempotency_key must be a non-empty string"})
        # 人の目シャドー: 事前タグは投入時にだけ受理する（結果を見てから
        # 付けることはできない）。フラグ off では従来どおり完全に無視する
        pre_tags = None
        if HUMANEYES:
            pre_tags, tag_err = validate_pre_tags(data.get("pre_tags"))
            if tag_err:
                return self._send(400, {"error": tag_err})
        # 第4ラウンド: 書き込みジョブの冪等キー提出（段階導入）。
        # 判定は effective_side_effect と同じ（ガード有効時の未申告は write
        # 扱い）。warn は受理して件数を数え、enforce は 400 で拒否する。
        # 読み取りジョブは対象外。本番は warn から始め、キー無し提出が
        # 0 件の観察期間を経てから enforce へ切り替える（設計追補を参照）。
        if IDEMPOTENCY in ("warn", "enforce") and not idem and effective_side_effect(data) == "write":
            if IDEMPOTENCY == "enforce":
                return self._send(400, {"error": "idempotency_key is required for write jobs"})
            _bump_counter("idempotency_missing_keys")
            print(f"IDEMPOTENCY_WARN write job without idempotency_key (kind={kind})",
                  file=sys.stderr, flush=True)
        outcome = None
        with db() as conn:
            if idem:
                # C2: 同一キーの再送は二重登録しない（UNIQUE 制約が最終防衛線）
                existing = conn.execute(
                    "SELECT id FROM jobs WHERE idempotency_key=?", (idem,)
                ).fetchone()
                if existing is not None:
                    outcome = (200, {"id": existing["id"], "deduplicated": True})
            if outcome is None:
                if _HAS_V2_COLUMNS:
                    # 第7ラウンド 項目2／4: 宛先ドメイン（原文と正規化キー）、
                    # 承認必須フラグ、内容ハッシュを投入時に固定する
                    domain_raw = data.get("domain") if isinstance(data.get("domain"), str) else None
                    domain_key = normalize_domain(domain_raw)
                    cur = conn.execute(
                        "INSERT INTO jobs (kind, payload, created_at, priority, deadline_at, on_expire, max_attempts, idempotency_key, side_effect, domain, domain_key, requires_approval, content_hash) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        (
                            kind, json.dumps(payload, ensure_ascii=False), time.time(),
                            data.get("priority") if data.get("priority") in (0, 1) else 0,
                            data.get("deadline_at") if isinstance(data.get("deadline_at"), (int, float)) else None,
                            data.get("on_expire") if data.get("on_expire") in ("escalate", "drop") else "escalate",
                            data.get("max_attempts") if isinstance(data.get("max_attempts"), int) and 1 <= data.get("max_attempts") <= 5 else 3,
                            idem,
                            effective_side_effect(data),
                            domain_raw,
                            domain_key,
                            1 if data.get("requires_approval") is True else 0,
                            job_content_hash(kind, payload, domain_key),
                        ),
                    )
                else:
                    cur = conn.execute(
                        "INSERT INTO jobs (kind, payload, created_at) VALUES (?, ?, ?)",
                        (kind, json.dumps(payload, ensure_ascii=False), time.time()),
                    )
                outcome = (201, {"id": cur.lastrowid})
        if HUMANEYES and pre_tags and outcome[0] == 201:
            # 新規登録のときだけ記録する。冪等キー再送（200）では初回の
            # タグを保持し、上書きも追記もしない（first-write-wins）
            _humaneyes_record_tags(outcome[1]["id"], pre_tags)
        return self._send(outcome[0], outcome[1])

    def _fencing_check(self, row, data):
        """① フェンシング照合。戻り値: (ok, reporter, error_message)

        - worker / lease_id / generation が送られた項目は必ず照合し、不一致は拒否
        - QUEUE_FENCING=enforce では worker と lease_id の未送信も拒否
        - transition（既定）では未送信の旧形式だけを受理する（移行措置）
        """
        reporter = data.get("worker")
        if reporter is not None:
            if not isinstance(reporter, str) or not reporter:
                return False, None, "worker is invalid"
            reporter = canonical_worker(reporter)
            # 第4ラウンド: 保持者側も正規化して比較する。claim 時に別名
            # （worker-b）で記録されたジョブを、正規名（worker-a）での
            # result が「保持者でない」と誤判定しないため
            if reporter != canonical_worker(row["worker"]):
                return False, None, "worker does not hold this claim"
        lease = data.get("lease_id")
        if lease is not None and lease != row["lease_id"]:
            return False, None, "lease_id does not match current claim"
        gen = data.get("generation")
        if gen is not None:
            if not isinstance(gen, int) or isinstance(gen, bool) or gen != row["generation"]:
                return False, None, "generation does not match current claim"
        if FENCING == "enforce" and (reporter is None or lease is None):
            return False, None, "worker and lease_id are required"
        if reporter is None:
            reporter = row["worker"]
            # 第4ラウンド: 観察用カウンタ。transition で旧形式（worker/lease
            # 無し）を受理した件数を数え、enforce 化の判断材料にする
            _bump_counter("fencing_legacy_results")
            print(f"FENCING_WARN legacy result without worker/lease for job (worker={reporter})",
                  file=sys.stderr, flush=True)
        return True, reporter, None

    def _result(self, job_id):
        data = self._body()
        status = data.get("status")
        if status not in ("done", "failed"):
            return self._send(400, {"error": "status must be done or failed"})
        # 人の目シャドー: outcome は status=done の確定時にだけ記録する。
        # 形式不正は状態を変える前に 400 で拒否する。failed では無視する
        result_outcome = None
        if HUMANEYES and status == "done":
            result_outcome, outcome_err = validate_outcome(data.get("outcome"))
            if outcome_err:
                return self._send(400, {"error": outcome_err})
        result_json = json.dumps(data.get("result"), ensure_ascii=False)
        now = time.time()
        # ② 全ての DB 更新を with ブロック内で終え、commit 完了後にだけ応答する
        outcome = None
        try:
            with db() as conn:
                row = conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
                if row is None:
                    outcome = (404, {"error": "not found"})
                elif row["status"] == "done" and status == "done" and row["result"] == result_json:
                    # コミット後の応答断などでの同一 done 再送: 上書きせず成功扱い
                    outcome = (200, {"ok": True, "deduplicated": True})
                elif row["status"] != "claimed":
                    outcome = (409, {"error": "job not in claimed state"})
                else:
                    ok, reporter, err = self._fencing_check(row, data)
                    if not ok:
                        outcome = (409, {"error": err})
                    else:
                        # ⑤ 照合と更新を一体にする: 状態・保持者・リースを
                        # UPDATE の条件に含め、0件なら何も変えず 409
                        fence_sql = " AND worker=? AND lease_id IS ?"
                        fence_params = (row["worker"], row["lease_id"])
                        if status == "done" or not (RETRY and _HAS_V2_COLUMNS):
                            cur = conn.execute(
                                "UPDATE jobs SET status=?, result=?, finished_at=?, lease_id=NULL "
                                f"WHERE id=? AND status='claimed'{fence_sql}",
                                (status, result_json, now, job_id) + fence_params,
                            )
                            if cur.rowcount == 0:
                                outcome = (409, {"error": "claim superseded"})
                            else:
                                # B3: last_seen は保持者でなく報告者に記録する
                                touch_worker(conn, reporter)
                                outcome = (200, {"ok": True})
                        else:
                            # failed かつ RETRY 有効: 分類してリトライ / dead
                            err_text = extract_error_text(data.get("result"))
                            declared = data.get("error_class")
                            eclass = declared if declared in ("transient", "permanent") else classify_error(err_text, data.get("result"))
                            attempts = row["attempts"] + 1
                            max_attempts = row["max_attempts"] or 3
                            # B2: attempts は実行回数。最大 max_attempts 回まで
                            if eclass == "permanent":
                                action = "dead"
                            elif eclass == "transient":
                                action = "retry" if attempts < max_attempts else "dead"
                            else:  # unknown は 1 回だけリトライ
                                action = "retry" if attempts <= 1 else "dead"
                            if action == "retry":
                                backoff = BACKOFF[min(attempts - 1, len(BACKOFF) - 1)]
                                cur = conn.execute(
                                    "UPDATE jobs SET status='queued', result=?, finished_at=NULL, worker=NULL, "
                                    "claimed_at=NULL, lease_id=NULL, attempts=?, error_class=?, last_error=?, "
                                    f"next_attempt_at=? WHERE id=? AND status='claimed'{fence_sql}",
                                    (result_json, attempts, eclass, err_text, now + backoff, job_id) + fence_params,
                                )
                            else:
                                cur = conn.execute(
                                    "UPDATE jobs SET status='dead', result=?, finished_at=?, lease_id=NULL, "
                                    "attempts=?, error_class=?, last_error=? "
                                    f"WHERE id=? AND status='claimed'{fence_sql}",
                                    (result_json, now, attempts, eclass, err_text, job_id) + fence_params,
                                )
                            if cur.rowcount == 0:
                                outcome = (409, {"error": "claim superseded"})
                            else:
                                touch_worker(conn, reporter)
                                outcome = (200, {"ok": True})
        except Exception as e:
            # commit 失敗等では 200 を返さない
            return self._send(500, {"error": f"result not committed: {e}"})
        if result_outcome and outcome == (200, {"ok": True}):
            # 新規の done 確定のときだけ記録する（同一 done の再送では
            # 二重に記録しない）
            _humaneyes_record_outcome(int(job_id), result_outcome, "result")
        return self._send(outcome[0], outcome[1])

    def _outcome(self, job_id):
        """人の目シャドー: 外部の検証係が成果指標を後から記録する経路。

        記録先はサイドカーのみ。本体の状態遷移には一切関与しない。
        """
        if not HUMANEYES:
            return self._send(404, {"error": "not found"})
        data = self._body()
        source = data.get("source")
        if source is not None and not isinstance(source, str):
            return self._send(400, {"error": "source must be a string"})
        outcome, err = validate_outcome({k: v for k, v in data.items() if k != "source"})
        if err:
            return self._send(400, {"error": err})
        with db() as conn:
            row = conn.execute("SELECT id FROM jobs WHERE id=?", (job_id,)).fetchone()
        if row is None:
            return self._send(404, {"error": "not found"})
        _humaneyes_record_outcome(row["id"], outcome, source or "endpoint")
        return self._send(201, {"ok": True})

    def _shadow(self, job_id):
        """人の目シャドー: 事前タグと成果指標の記録を返す（読み取り専用）。"""
        if not HUMANEYES:
            return self._send(404, {"error": "not found"})
        with db() as conn:
            row = conn.execute("SELECT id FROM jobs WHERE id=?", (job_id,)).fetchone()
        if row is None:
            return self._send(404, {"error": "not found"})
        jid = row["id"]
        tags = None
        outcomes = []
        try:
            with _humaneyes_conn() as conn:
                trow = conn.execute("SELECT * FROM job_tags WHERE job_id=?", (jid,)).fetchone()
                if trow is not None:
                    tags = {
                        "task_mode": trow["task_mode"],
                        "blast_radius": trow["blast_radius"],
                        "input_volume": trow["input_volume"],
                        "has_oracle": None if trow["has_oracle"] is None else bool(trow["has_oracle"]),
                        "unmeasurable_gate": None if trow["unmeasurable_gate"] is None else bool(trow["unmeasurable_gate"]),
                        "recorded_at": trow["recorded_at"],
                    }
                outcomes = [
                    {
                        "first_pass": None if r["first_pass"] is None else bool(r["first_pass"]),
                        "rework": None if r["rework"] is None else bool(r["rework"]),
                        "recorded_at": r["recorded_at"],
                        "source": r["source"],
                    }
                    for r in conn.execute(
                        "SELECT * FROM job_outcomes WHERE job_id=? ORDER BY id", (jid,)
                    )
                ]
        except Exception as e:
            return self._send(500, {"error": f"shadow read failed: {e}"})
        return self._send(200, {"job_id": jid, "tags": tags, "outcomes": outcomes})

    # D-20261207-1: ハートビートで申告できるワーカーの状態
    HEARTBEAT_STATES = ("working", "waiting_external", "waiting_human")

    def _heartbeat(self, job_id):
        """C1: リース延長。保持者とリースが一致する claimed だけ claimed_at を更新する。

        heartbeat を送らないワーカーは従来どおり CLAIM_TIMEOUT で回収される。
        D-20261207-1: 任意の state（状態分離）を workers.last_state に記録する。
        state を送らない従来形式もそのまま受理する。
        """
        data = self._body()
        state = data.get("state")
        if state is not None and state not in self.HEARTBEAT_STATES:
            return self._send(400, {"error": "state is invalid"})
        outcome = None
        try:
            with db() as conn:
                row = conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
                if row is None:
                    outcome = (404, {"error": "not found"})
                elif row["status"] != "claimed":
                    outcome = (409, {"error": "job not in claimed state"})
                else:
                    worker = data.get("worker")
                    lease = data.get("lease_id")
                    if not isinstance(worker, str) or not worker or not lease:
                        outcome = (400, {"error": "worker and lease_id are required"})
                    # 第4ラウンド: 保持者側も正規化して比較する（_fencing_check と同じ理由）
                    elif canonical_worker(worker) != canonical_worker(row["worker"]) or lease != row["lease_id"]:
                        outcome = (409, {"error": "worker/lease does not hold this claim"})
                    else:
                        cur = conn.execute(
                            "UPDATE jobs SET claimed_at=? WHERE id=? AND status='claimed' "
                            "AND worker=? AND lease_id IS ?",
                            (time.time(), job_id, row["worker"], row["lease_id"]),
                        )
                        if cur.rowcount == 0:
                            outcome = (409, {"error": "claim superseded"})
                        else:
                            touch_worker(conn, canonical_worker(worker))
                            if state is not None and _HAS_WORKERS_TABLE:
                                conn.execute(
                                    "UPDATE workers SET last_state=? WHERE name=?",
                                    (state, row["worker"]),
                                )
                            outcome = (200, {"ok": True, "generation": row["generation"], "state": state})
        except Exception as e:
            return self._send(500, {"error": f"heartbeat not committed: {e}"})
        return self._send(outcome[0], outcome[1])

    def _admin_ok(self):
        """承認操作の認可。管理者トークン設定時はそれが必須（requeue と
        同一の意味論）。未設定時は門前を通った作業用トークンで受理する。"""
        if ADMIN_TOKEN and self.headers.get("Authorization") != f"Bearer {ADMIN_TOKEN}":
            return False
        return True

    def _create_claim(self):
        """学習ループ 5: claim 台帳への登録（承認操作として管理者系のみ）。"""
        if not KNOWLEDGE:
            return self._send(404, {"error": "not found"})
        if not self._admin_ok():
            return self._send(401, {"error": "admin authorization required"})
        try:
            data = self._body()
        except Exception:
            return self._send(400, {"error": "invalid JSON body"})
        if not isinstance(data, dict):
            return self._send(400, {"error": "invalid JSON body"})
        subject = data.get("subject")
        claim_key = data.get("claim_key")
        if not (isinstance(subject, str) and subject.strip() and len(subject) <= 200):
            return self._send(400, {"error": "subject (non-empty string) is required"})
        if not (isinstance(claim_key, str) and claim_key.strip() and len(claim_key) <= 200):
            return self._send(400, {"error": "claim_key (non-empty string) is required"})
        if "claim_value" not in data or data["claim_value"] is None:
            return self._send(400, {"error": "claim_value is required"})
        claim_value = data["claim_value"]
        if not isinstance(claim_value, str):
            claim_value = json.dumps(claim_value, ensure_ascii=False)
        if len(claim_value) > 4000:
            return self._send(400, {"error": "claim_value is too long"})
        source = data.get("source")
        if source is not None and not (isinstance(source, str) and len(source) <= 200):
            return self._send(400, {"error": "source must be a string"})
        valid_until = data.get("valid_until")
        if valid_until is not None and not isinstance(valid_until, (int, float)):
            return self._send(400, {"error": "valid_until must be a number (epoch sec)"})
        now = time.time()
        with db() as conn:
            cur = conn.execute(
                "INSERT INTO knowledge_claims (subject, claim_key, claim_value, source, "
                "valid_from, valid_until, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                (subject.strip(), claim_key.strip(), claim_value, source, now, valid_until, now),
            )
            claim_id = cur.lastrowid
        return self._send(201, {"ok": True, "id": claim_id})

    def _invalidate_claim(self, claim_id):
        """学習ループ 5: claim の無効化。削除はせず、時刻と理由を記録する。"""
        if not KNOWLEDGE:
            return self._send(404, {"error": "not found"})
        if not self._admin_ok():
            return self._send(401, {"error": "admin authorization required"})
        try:
            data = self._body()
        except Exception:
            return self._send(400, {"error": "invalid JSON body"})
        if not isinstance(data, dict):
            return self._send(400, {"error": "invalid JSON body"})
        reason = data.get("reason")
        if not (isinstance(reason, str) and reason.strip() and len(reason) <= 2000):
            return self._send(400, {"error": "reason (non-empty string) is required"})
        now = time.time()
        with db() as conn:
            row = conn.execute(
                "SELECT invalidated_at FROM knowledge_claims WHERE id=?", (claim_id,)
            ).fetchone()
            if row is None:
                return self._send(404, {"error": "not found"})
            if row["invalidated_at"] is not None:
                return self._send(409, {"error": "claim already invalidated"})
            conn.execute(
                "UPDATE knowledge_claims SET invalidated_at=?, invalidate_reason=? "
                "WHERE id=? AND invalidated_at IS NULL",
                (now, reason.strip(), claim_id),
            )
        return self._send(200, {"ok": True, "id": int(claim_id)})

    def _list_claims(self, parsed):
        """学習ループ 5: claim 台帳の読み取り。active=1 で有効なものだけ
        （未無効化・有効期間内・開始済み）に絞る。各行に active を付ける。"""
        if not KNOWLEDGE:
            return self._send(404, {"error": "not found"})
        qs = parse_qs(parsed.query)
        subject = (qs.get("subject") or [None])[0]
        claim_key = (qs.get("claim_key") or [None])[0]
        active_only = (qs.get("active") or ["0"])[0] == "1"
        now = time.time()
        sql = "SELECT * FROM knowledge_claims WHERE 1=1"
        args = []
        if subject:
            sql += " AND subject=?"; args.append(subject)
        if claim_key:
            sql += " AND claim_key=?"; args.append(claim_key)
        sql += " ORDER BY id DESC LIMIT 200"
        with db() as conn:
            rows = conn.execute(sql, args).fetchall()
        out = []
        for r in rows:
            d = dict(r)
            d["active"] = (
                d["invalidated_at"] is None
                and d["valid_from"] <= now
                and (d["valid_until"] is None or d["valid_until"] >= now)
            )
            if active_only and not d["active"]:
                continue
            out.append(d)
        return self._send(200, {"claims": out})

    def _learning_draft(self):
        """学習ループ 2: 改善案の起案を手動実行する（管理者系のみ）。
        起案されるのは draft のみで、有効化は承認ゲート側の判断。"""
        if not LEARNING:
            return self._send(404, {"error": "not found"})
        if not self._admin_ok():
            return self._send(401, {"error": "admin authorization required"})
        now = time.time()
        with db() as conn:
            drafted = draft_improvement_proposals(conn, now)
        return self._send(200, {"ok": True, "drafted": drafted})

    def _list_proposals(self, parsed):
        """学習ループ 2: 起案済み改善案の読み取り。"""
        if not LEARNING:
            return self._send(404, {"error": "not found"})
        qs = parse_qs(parsed.query)
        status = (qs.get("status") or [None])[0]
        sql = "SELECT * FROM improvement_proposals WHERE 1=1"
        args = []
        if status:
            sql += " AND status=?"; args.append(status)
        sql += " ORDER BY id DESC LIMIT 200"
        with db() as conn:
            rows = conn.execute(sql, args).fetchall()
        out = []
        for r in rows:
            d = dict(r)
            if d["evidence"]:
                try:
                    d["evidence"] = json.loads(d["evidence"])
                except json.JSONDecodeError:
                    pass
            out.append(d)
        return self._send(200, {"proposals": out})

    def _approve(self, job_id):
        """第7ラウンド 項目4（D-20261207-3 本体）: 承認の記録。

        承認は「ジョブID＋宛先（domain_key）＋内容ハッシュ＋有効期限」に
        結びつけて approvals へ記録する。内容ハッシュは承認時点のジョブの
        内容（kind＋payload＋宛先）からサーバーが計算し、投入時に固定した
        jobs.content_hash と一致しなければ 409 を返す（内容が変わっていたら
        その内容では承認できない）。承認の対象はワーカーではないため、
        フェイルオーバーで実行ワーカーが変わっても承認は失効しない。
        承認操作のため管理者系のみ（requeue と同一の認可意味論）。
        """
        if APPROVAL == "off" or not _HAS_V2_COLUMNS:
            return self._send(404, {"error": "not found"})
        if not self._admin_ok():
            return self._send(401, {"error": "admin authorization required"})
        try:
            data = self._body()
        except Exception:
            return self._send(400, {"error": "invalid JSON body"})
        if not isinstance(data, dict):
            return self._send(400, {"error": "invalid JSON body"})
        actor = data.get("actor")
        reason = data.get("reason")
        if not (isinstance(actor, str) and actor.strip() and len(actor) <= 200):
            return self._send(400, {"error": "actor (non-empty string) is required"})
        if not (isinstance(reason, str) and reason.strip() and len(reason) <= 2000):
            return self._send(400, {"error": "reason (non-empty string) is required"})
        ttl = data.get("expires_in_sec", APPROVAL_DEFAULT_TTL_SEC)
        if (not isinstance(ttl, (int, float)) or isinstance(ttl, bool)
                or not (60 <= ttl <= APPROVAL_MAX_TTL_SEC)):
            return self._send(400, {"error": "expires_in_sec must be between 60 and 604800"})
        now = time.time()
        with db() as conn:
            row = conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
            if row is None:
                return self._send(404, {"error": "not found"})
            try:
                payload = json.loads(row["payload"])
            except json.JSONDecodeError:
                payload = {}
            current_hash = job_content_hash(row["kind"], payload, row["domain_key"])
            stored_hash = row["content_hash"]
            if stored_hash is not None and stored_hash != current_hash:
                return self._send(409, {
                    "error": "job content changed since submit; approval binds to the submitted content"})
            if stored_hash is None:
                # 列追加より前に投入された旧ジョブは、承認時にハッシュを固定する
                conn.execute("UPDATE jobs SET content_hash=? WHERE id=?",
                             (current_hash, job_id))
            cur = conn.execute(
                "INSERT INTO approvals (job_id, destination, domain_key, content_hash, "
                "actor, reason, created_at, expires_at, status) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'active')",
                (int(job_id), row["domain"], row["domain_key"], current_hash,
                 actor.strip(), reason.strip(), now, now + ttl),
            )
            approval_id = cur.lastrowid
        return self._send(201, {"ok": True, "id": approval_id, "job_id": int(job_id),
                                "content_hash": current_hash, "expires_at": now + ttl})

    def _revoke_approval(self, approval_id):
        """第7ラウンド 項目4: 承認の取り消し。削除はせず、status と
        取り消しの記録（誰が・いつ・なぜ）を残す。"""
        if APPROVAL == "off" or not _HAS_V2_COLUMNS:
            return self._send(404, {"error": "not found"})
        if not self._admin_ok():
            return self._send(401, {"error": "admin authorization required"})
        try:
            data = self._body()
        except Exception:
            return self._send(400, {"error": "invalid JSON body"})
        if not isinstance(data, dict):
            return self._send(400, {"error": "invalid JSON body"})
        actor = data.get("actor")
        reason = data.get("reason")
        if not (isinstance(actor, str) and actor.strip() and len(actor) <= 200):
            return self._send(400, {"error": "actor (non-empty string) is required"})
        if not (isinstance(reason, str) and reason.strip() and len(reason) <= 2000):
            return self._send(400, {"error": "reason (non-empty string) is required"})
        now = time.time()
        with db() as conn:
            row = conn.execute("SELECT status FROM approvals WHERE id=?",
                               (approval_id,)).fetchone()
            if row is None:
                return self._send(404, {"error": "not found"})
            if row["status"] != "active":
                return self._send(409, {"error": "approval is not active"})
            cur = conn.execute(
                "UPDATE approvals SET status='revoked', revoked_at=?, revoked_by=?, "
                "revoke_reason=? WHERE id=? AND status='active'",
                (now, actor.strip(), reason.strip(), approval_id),
            )
            if cur.rowcount == 0:
                return self._send(409, {"error": "approval is not active"})
        return self._send(200, {"ok": True, "id": int(approval_id)})

    def _list_approvals(self, parsed):
        """第7ラウンド 項目4: 承認の一覧。各行に valid（status='active'・
        期限内・内容ハッシュが現在のジョブの内容ハッシュと一致）を付ける。"""
        if APPROVAL == "off" or not _HAS_V2_COLUMNS:
            return self._send(404, {"error": "not found"})
        qs = parse_qs(parsed.query)
        job_id = (qs.get("job_id") or [None])[0]
        status = (qs.get("status") or [None])[0]
        sql = ("SELECT a.*, j.content_hash AS job_content_hash FROM approvals a "
               "LEFT JOIN jobs j ON j.id = a.job_id WHERE 1=1")
        args = []
        if job_id:
            sql += " AND a.job_id=?"
            args.append(job_id)
        if status:
            sql += " AND a.status=?"
            args.append(status)
        sql += " ORDER BY a.id DESC LIMIT 200"
        now = time.time()
        with db() as conn:
            rows = conn.execute(sql, args).fetchall()
        out = []
        for r in rows:
            d = dict(r)
            d["valid"] = (
                d["status"] == "active" and d["expires_at"] > now
                and d["job_content_hash"] is not None
                and d["content_hash"] == d["job_content_hash"]
            )
            out.append(d)
        return self._send(200, {"approvals": out})

    def _requeue(self, job_id):
        if not ((RETRY or WRITE_GUARD or PROPOSAL_HOLD) and _HAS_V2_COLUMNS):
            return self._send(404, {"error": "not found"})
        # 第4ラウンド (1a): QUEUE_ADMIN_TOKEN 設定時は管理者トークンでのみ受理
        # する。作業用トークン（QUEUE_TOKEN）だけでは 401。ワーカーは管理者
        # トークンを持たないため、自分のジョブを自分で戻す経路は存在しない。
        # actor 文字列は管理者トークン保持者の自己申告であり、個人への結び
        # つけまでは担保しない（残る穴。D3 本体で扱う）。
        if ADMIN_TOKEN and self.headers.get("Authorization") != f"Bearer {ADMIN_TOKEN}":
            return self._send(401, {"error": "admin authorization required"})
        try:
            data = self._body()
        except Exception:
            return self._send(400, {"error": "invalid JSON body"})
        if not isinstance(data, dict):
            return self._send(400, {"error": "invalid JSON body"})
        # 第3ラウンド (hold)＋第4ラウンド (1b: dead へ拡大): 承認者と理由は
        # 両経路とも必須。hold→dead の迂回はコード上存在しない（dead へ送る
        # のは claimed からのみ。recycle_stale／_result は claimed 行だけを
        # 対象にし、hold 行には触れない）が、dead 復帰自体の記録なし復帰も
        # 塞ぐため、経路によらず必須とした。
        actor = data.get("actor")
        reason = data.get("reason")
        if not (isinstance(actor, str) and actor.strip() and len(actor) <= 200):
            return self._send(400, {"error": "actor (non-empty string) is required"})
        if not (isinstance(reason, str) and reason.strip() and len(reason) <= 2000):
            return self._send(400, {"error": "reason (non-empty string) is required"})
        # 第5ラウンド (A-5): dead からの「手動」復帰は QUEUE_RETRY（自動
        # 再試行）とは独立に常時可能とする。根拠：RETRY off の間は dead が
        # API から戻せず、監査経路（管理者トークン＋actor／reason＋
        # requeue_log）を迂回する運用が発生しうるため（Q-20261207-14
        # duet／gemini）。自動再試行の有効化とは分離し、手動だけを先に開く。
        # hold（結果照合待ち）の再投入は「結果を照合した」という人の判断を
        # 前提とし、WRITE_GUARD／PROPOSAL_HOLD 有効時に戻せる。
        # 第7ラウンド: failed も手動復帰の対象に加える（本人決定
        # 2026-12-08 04:54）。根拠は dead の手動復帰（A-5）と同じ：RETRY
        # off の間 failed は終端で、API から戻す経路が無いと監査経路を
        # 迂回する再投入が発生する。承認要件（管理者トークン＋actor／
        # reason＋requeue_log）は dead／hold と同一。自動再試行は従来
        # どおり QUEUE_RETRY の管轄で、本変更では有効化しない。
        states = ["dead", "failed"]
        if WRITE_GUARD or PROPOSAL_HOLD:
            states.append("hold")
        ph = ",".join("?" * len(states))
        now = time.time()
        outcome = None
        try:
            with db() as conn:
                row = conn.execute("SELECT status FROM jobs WHERE id=?", (job_id,)).fetchone()
                if row is None:
                    outcome = (404, {"error": "not found"})
                elif row["status"] not in states:
                    outcome = (409, {"error": "job not in dead/failed/hold state"})
                else:
                    from_status = row["status"]
                    # 第4ラウンド (1c): 記録と遷移を同一トランザクションで
                    # 確定させる。UPDATE の条件に status を含めるため、並行
                    # する二重 requeue は片方だけが成功し、もう片方は 0 件で
                    # 409 になる。記録なし復帰・二重復帰は起きない。
                    # generation はリセットしない（旧世代の result を再取得後も拒否するため）
                    cur = conn.execute(
                        "UPDATE jobs SET status='queued', attempts=0, error_class=NULL, last_error=NULL, "
                        "next_attempt_at=NULL, worker=NULL, claimed_at=NULL, finished_at=NULL, lease_id=NULL "
                        f"WHERE id=? AND status IN ({ph})",
                        (job_id, *states),
                    )
                    if cur.rowcount == 0:
                        outcome = (409, {"error": "job not in dead/failed/hold state"})
                    else:
                        conn.execute(
                            "INSERT INTO requeue_log (job_id, actor, reason, from_status, created_at) "
                            "VALUES (?, ?, ?, ?, ?)",
                            (job_id, actor.strip(), reason.strip(), from_status, now),
                        )
                        outcome = (200, {"ok": True, "from_status": from_status})
        except Exception as e:
            # commit 失敗等では 200 を返さない（記録と遷移のどちらかだけが
            # 残る状態を作らない）
            return self._send(500, {"error": f"requeue not committed: {e}"})
        return self._send(outcome[0], outcome[1])


if __name__ == "__main__":
    if not TOKEN:
        raise SystemExit("QUEUE_TOKEN is required")
    init_db()
    if QUOTA:
        _warn = q2_inert_warning()
        if _warn:
            print(_warn, file=sys.stderr, flush=True)
    ThreadingHTTPServer((BIND, PORT), Handler).serve_forever()
