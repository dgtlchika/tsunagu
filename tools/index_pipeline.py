#!/usr/bin/env python3
"""指数パイプライン（Q-20261207-16／17／18 の実装、第7ラウンド項目5）。

検証候補の採点を「登録→複数レーンの内訳つき採点→小項目ごとの中央値で
統合→事前スコアの固定→指数順の出力」まで型化する読み取り専用ツール。
正本（verification_queue.md）は書き換えない。出力は下書き（統合記録 JSON
と回答フォーム Markdown）であり、正本への反映は人の承認を通してから
行う（承認ゲート付き。本人決定 2026-12-08 04:53）。

統合方式（Q-16 の本人決定）:
  - 小項目ごとにレーン間の中央値を取り、そこから V・B・指数を計算し直す
  - 内訳＋根拠（rationale）が無い採点は受け付けない
  - 判定区分の穴（指数300以上でも片軸15未満）を「保留・片軸不足」と
    明示し、実測投入からは外す（dot 指摘）
  - レーン間で判定が割れた候補は「判定割れ」として人が見る対象にする

確からしさ表示（Q-17）:
  別の点数は付けず、「未確認の材料」と「何が確認できれば判定が変わるか」
  で示す。取れなかった材料は 0 点扱いにせず「未確認」とする。
  回答フォームには判定の有効期限を含める。

B軸の実数化（Q-18）:
  実数（表示数・経過時間・反応数・平常比・出現量の段階）は主観採点と
  併記する（必須記録）。点数への反映はしない。補正係数は試験表示のみ
  （平常比→0.85〜1.20 の上限つき係数と、補正後 B の併記）で、公式の
  指数は変えない。係数の採否は「実数と実績のペア」が貯まってから
  別途判断する（duet 案）。

使い方:
  python3 tools/index_pipeline.py integrate input.json
      [--out-json record.json] [--out-md form.md] [--now EPOCH]
  入力 JSON の形式は README 相当を本ファイル末尾の docstring に記載。
"""
import hashlib
import json
import math
import statistics
import sys
import time

SCORING_VERSION = "1.0"

# 採点ルーブリック（verification_queue.md の配点が正本）
RUBRIC = {
    "V1": 8, "V2": 6, "V3": 6, "V4": 5,
    "B1": 5, "B2": 4, "B3": 4, "B4": 4, "B5": 3, "B6": 3, "B7": 2,
}
V_ITEMS = ["V1", "V2", "V3", "V4"]
B_ITEMS = ["B1", "B2", "B3", "B4", "B5", "B6", "B7"]
ALL_ITEMS = V_ITEMS + B_ITEMS

LINE_INSTANT = 300      # 即実施の指数ライン
LINE_HOLD = 150         # 保留の下限（未満は却下）
AXIS_GATE = 15          # 即実施の軸ゲート（V・B とも）
DEFAULT_TTL_SEC = 72 * 3600  # 判定の有効期限（既定72時間）


def classify(index, v, b):
    """判定区分。指数300以上・片軸15未満の穴は「保留・片軸不足」。"""
    if index >= LINE_INSTANT and v >= AXIS_GATE and b >= AXIS_GATE:
        return "即実施"
    if index >= LINE_INSTANT:
        return "保留・片軸不足"
    if index >= LINE_HOLD:
        return "保留"
    return "却下"


def validate_input(data):
    """入力の検証。問題の一覧 [(field, message), ...] を返す。"""
    problems = []
    if not isinstance(data, dict):
        return [("input", "input (object) is required")]
    if not (isinstance(data.get("candidate_id"), str) and data["candidate_id"].strip()):
        problems.append(("candidate_id", "candidate_id (non-empty string) is required"))
    if not (isinstance(data.get("title"), str) and data["title"].strip()):
        problems.append(("title", "title (non-empty string) is required"))
    lanes = data.get("lanes")
    if not (isinstance(lanes, list) and lanes):
        problems.append(("lanes", "lanes (non-empty array) is required"))
        return problems
    for i, lane in enumerate(lanes):
        name = lane.get("lane") if isinstance(lane, dict) else None
        if not (isinstance(name, str) and name.strip()):
            problems.append((f"lanes[{i}]", "lane name is required"))
            continue
        scores = lane.get("scores")
        if not isinstance(scores, dict) or not scores:
            problems.append((f"lanes[{i}]", f"lane {name}: scores are required"))
            continue
        rationale = lane.get("rationale") or {}
        for item, val in scores.items():
            if item not in RUBRIC:
                problems.append((f"lanes[{i}].scores", f"lane {name}: unknown sub-item {item}"))
                continue
            if val is None:
                continue  # 未確認として申告された項目は 0 点扱いにしない
            if not isinstance(val, (int, float)) or isinstance(val, bool):
                problems.append((f"lanes[{i}].scores.{item}",
                                 f"lane {name}: {item} must be a number"))
                continue
            if not (0 <= val <= RUBRIC[item]):
                problems.append((f"lanes[{i}].scores.{item}",
                                 f"lane {name}: {item} must be between 0 and {RUBRIC[item]}"))
            r = rationale.get(item)
            if not (isinstance(r, str) and r.strip()):
                problems.append((f"lanes[{i}].rationale.{item}",
                                 f"lane {name}: rationale for {item} is required"))
    return problems


def _median_or_none(values):
    vals = [v for v in values if v is not None]
    if not vals:
        return None
    return statistics.median(vals)


def trial_coefficient(actuals):
    """Q-18: 平常比からの補正係数（試験表示のみ。公式指数は変えない）。

    戻り値 (coefficient, basis)。平常比の材料が無ければ (None, None)。
    係数は 0.85〜1.20 の範囲に上限つき（duet 案の 0.8〜1.2 に準拠し、
    初期は僅かに狭く取る）。
    """
    if not actuals:
        return None, None
    views = actuals.get("views")
    base = actuals.get("author_baseline_views")
    if not (isinstance(views, (int, float)) and isinstance(base, (int, float)) and base > 0):
        return None, None
    ratio = views / base
    if ratio < 0.5:
        coef = 0.85
    elif ratio < 1.0:
        coef = 0.95
    elif ratio < 2.0:
        coef = 1.05
    elif ratio < 5.0:
        coef = 1.12
    else:
        coef = 1.20
    return coef, f"平常比 {ratio:.2f}（表示 {views} ÷ 平常中央値 {base}）"


def derive_actuals(actuals):
    """実数の併記用に派生指標を計算する。取れないものは None（未確認）。"""
    out = dict(actuals or {})
    views = out.get("views")
    elapsed = out.get("elapsed_hours")
    out["velocity_per_hour"] = (
        views / elapsed if isinstance(views, (int, float))
        and isinstance(elapsed, (int, float)) and elapsed > 0 else None)
    base = out.get("author_baseline_views")
    out["baseline_ratio"] = (
        views / base if isinstance(views, (int, float))
        and isinstance(base, (int, float)) and base > 0 else None)
    rp = out.get("reposts")
    out["repost_rate"] = (
        rp / views if isinstance(rp, (int, float))
        and isinstance(views, (int, float)) and views > 0 else None)
    q = out.get("quotes")
    out["quote_ratio"] = (
        q / rp if isinstance(q, (int, float))
        and isinstance(rp, (int, float)) and rp > 0 else None)
    likes = out.get("likes")
    bm = out.get("bookmarks")
    out["bookmark_ratio"] = (
        bm / likes if isinstance(bm, (int, float))
        and isinstance(likes, (int, float)) and likes > 0 else None)
    return out


def integrate(data, now=None):
    """複数レーンの採点を統合し、事前スコア記録を作る。

    戻り値: (record, problems)。problems が空でなければ record は None。
    """
    problems = validate_input(data)
    if problems:
        return None, problems
    now = time.time() if now is None else now
    lanes = data["lanes"]

    medians = {}
    coverage = {}
    for item in ALL_ITEMS:
        vals = []
        for lane in lanes:
            scores = lane.get("scores") or {}
            if item in scores:
                vals.append(scores.get(item))
        coverage[item] = {
            "scored": sum(1 for v in vals if v is not None),
            "unconfirmed": sum(1 for v in vals if v is None),
            "missing": len(lanes) - len(vals),
        }
        medians[item] = _median_or_none(vals)

    missing_items = [i for i in ALL_ITEMS if medians[i] is None]
    if missing_items:
        v = b = index = None
        classification = "保留・根拠不足"
    else:
        v = sum(medians[i] for i in V_ITEMS)
        b = sum(medians[i] for i in B_ITEMS)
        index = int(math.floor(v * b + 0.5))
        classification = classify(index, v, b)

    # レーン別の判定（割れの検出用）
    lane_verdicts = {}
    for lane in lanes:
        scores = lane.get("scores") or {}
        if any(scores.get(i) is None for i in ALL_ITEMS):
            lane_verdicts[lane["lane"]] = "判定不能（未確認あり）"
            continue
        lv = sum(scores[i] for i in V_ITEMS)
        lb = sum(scores[i] for i in B_ITEMS)
        lane_verdicts[lane["lane"]] = classify(int(math.floor(lv * lb + 0.5)), lv, lb)
    distinct = set(lane_verdicts.values())
    disagreement = len(distinct) > 1

    actuals = derive_actuals(data.get("actuals"))
    coef, coef_basis = trial_coefficient(data.get("actuals"))
    adjusted_b = None
    if coef is not None and b is not None:
        adjusted_b = min(25, int(math.floor(b * coef + 0.5)))

    # 確からしさ: 何が確認できれば判定が変わるか
    conditions = []
    if missing_items:
        conditions.append(
            "未確認の小項目 " + "・".join(missing_items) +
            " の採点が揃えば判定が確定する（現状は根拠不足で保留）")
    if v is not None:
        if v < AXIS_GATE:
            conditions.append(f"V があと {AXIS_GATE - v:g} 点上がれば軸ゲート（15）に届く")
        if b < AXIS_GATE:
            conditions.append(f"B があと {AXIS_GATE - b:g} 点上がれば軸ゲート（15）に届く")
        if index < LINE_INSTANT and v >= AXIS_GATE and b >= AXIS_GATE:
            conditions.append(
                f"指数300まであと {LINE_INSTANT - index} 点"
                f"（V+1 で +{b:g}、B+1 で +{v:g} の効き）")
        if classification == "即実施":
            conditions.append(
                f"V が {v - (AXIS_GATE - 1):g} 点以上、B が {b - (AXIS_GATE - 1):g} 点以上"
                f"下がるか、指数が {index - (LINE_INSTANT - 1)} 以上下がると即実施から外れる")
    unconfirmed_actuals = [
        k for k in ("views", "elapsed_hours", "likes", "reposts", "quotes",
                    "bookmarks", "author_baseline_views", "appearance_tier")
        if actuals.get(k) is None
    ]

    ttl = data.get("ttl_sec") or DEFAULT_TTL_SEC
    record = {
        "candidate_id": data["candidate_id"],
        "title": data["title"],
        "source_url": data.get("source_url"),
        "scoring_version": SCORING_VERSION,
        "scored_at": now,
        "expires_at": now + ttl,
        "lanes": [lane["lane"] for lane in lanes],
        # 監査可能性のため、各レーンの内訳と根拠を全て残す（Q-16 統合メモ）
        "lane_scores": {
            lane["lane"]: {"scores": lane.get("scores") or {},
                           "rationale": lane.get("rationale") or {}}
            for lane in lanes
        },
        "medians": medians,
        "coverage": coverage,
        "V": v,
        "B": b,
        "index": index,
        "classification": classification,
        "lane_verdicts": lane_verdicts,
        "disagreement": disagreement,
        "safety_first": (medians.get("V4") is not None and medians["V4"] <= 1),
        "actuals": actuals,
        "unconfirmed_actuals": unconfirmed_actuals,
        "trial_coefficient": coef,
        "trial_coefficient_basis": coef_basis,
        "adjusted_B_trial": adjusted_b,
        "confidence": {
            "missing_items": missing_items,
            "partial_items": [i for i in ALL_ITEMS
                              if coverage[i]["scored"] and
                              (coverage[i]["unconfirmed"] or coverage[i]["missing"])],
            "conditions_to_change": conditions,
        },
        "similar": data.get("similar"),
        "status": "draft",  # 承認ゲート: 正本への反映は人が行う
    }
    canon = json.dumps(record, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    record["record_hash"] = hashlib.sha256(canon.encode("utf-8")).hexdigest()
    return record, []


def _fmt_num(x):
    if x is None:
        return "未確認"
    if isinstance(x, float) and x == int(x):
        return str(int(x))
    return str(x)


def render_form(record, now=None):
    """Q-17 の回答フォーム（Markdown）。先頭に判定＋指数＋決め手。"""
    now = time.time() if now is None else now
    expired = now > record["expires_at"]
    lines = []
    lines.append(f"# 採点票 {record['candidate_id']}: {record['title']}")
    lines.append("")
    head = f"判定: **{record['classification']}**"
    if record["index"] is not None:
        head += f"／指数 **{record['index']}**（V {_fmt_num(record['V'])} × B {_fmt_num(record['B'])}）"
    if record["disagreement"]:
        head += "／⚠ レーン間で判定が割れている（人が見る対象）"
    if record["safety_first"]:
        head += "／⚠ V4 が 0〜1: 指数にかかわらず安全対策が先"
    if expired:
        head += "／⚠ 判定の有効期限を過ぎている（再採点が必要）"
    lines.append(head)
    lines.append(f"判定の有効期限: {time.strftime('%Y-%m-%d %H:%M', time.localtime(record['expires_at']))}"
                 f"（採点版 {record['scoring_version']}、状態: {record['status']}＝承認待ちの下書き）")
    lines.append("")
    lines.append("## 内訳（小項目ごとの中央値）")
    lines.append("")
    lane_names = record["lanes"]
    lines.append("| 項目 | " + " | ".join(lane_names) + " | 中央値 |")
    lines.append("|---|" + "---|" * len(lane_names) + "---|")
    for item in ALL_ITEMS:
        cells = []
        for name in lane_names:
            v = (record["lane_scores"].get(name, {}).get("scores") or {}).get(item)
            cells.append(_fmt_num(v))
        lines.append(f"| {item} | " + " | ".join(cells) +
                     f" | {_fmt_num(record['medians'][item])} |")
    lines.append("")
    lines.append("## 実数の併記（Q-18: 点数へは未反映）")
    lines.append("")
    a = record["actuals"]
    lines.append(f"- 表示数: {_fmt_num(a.get('views'))}／経過時間: {_fmt_num(a.get('elapsed_hours'))}h"
                 f"／伸び速度: {_fmt_num(a.get('velocity_per_hour'))} /h")
    lines.append(f"- 反応: いいね {_fmt_num(a.get('likes'))}／リポスト {_fmt_num(a.get('reposts'))}"
                 f"（率 {_fmt_num(a.get('repost_rate'))}）／引用 {_fmt_num(a.get('quotes'))}"
                 f"（引用÷リポスト {_fmt_num(a.get('quote_ratio'))}）"
                 f"／ブックマーク {_fmt_num(a.get('bookmarks'))}（÷いいね {_fmt_num(a.get('bookmark_ratio'))}）")
    lines.append(f"- 平常比: {_fmt_num(a.get('baseline_ratio'))}／出現量の段階: {_fmt_num(a.get('appearance_tier'))}")
    if record["trial_coefficient"] is not None:
        lines.append(f"- 補正係数（試験表示のみ）: {record['trial_coefficient']}"
                     f"（{record['trial_coefficient_basis']}）→ 補正後 B の併記: {record['adjusted_B_trial']}"
                     f"（公式の指数は主観 B のまま）")
    else:
        lines.append("- 補正係数（試験表示のみ）: 未確認（平常比の材料なし）")
    if record["unconfirmed_actuals"]:
        lines.append(f"- 未確認の実数: {'・'.join(record['unconfirmed_actuals'])}（0 点扱いにはしない）")
    lines.append("")
    lines.append("## 確からしさ")
    lines.append("")
    conf = record["confidence"]
    if conf["missing_items"]:
        lines.append(f"- 採点が揃っていない小項目: {'・'.join(conf['missing_items'])}")
    if conf["partial_items"]:
        lines.append(f"- 一部レーンが未確認・未提出の小項目: {'・'.join(conf['partial_items'])}")
    for c in conf["conditions_to_change"]:
        lines.append(f"- 判定が変わる条件: {c}")
    if not (conf["missing_items"] or conf["partial_items"] or conf["conditions_to_change"]):
        lines.append("- 材料は揃っており、判定が変わる条件は検出されていない")
    lines.append("")
    lines.append("## 類似候補")
    lines.append("")
    lines.append(record.get("similar") or "（未入力。主張の型と検証方法の近さで選ぶ）")
    lines.append("")
    lines.append(f"record_hash: {record['record_hash']}")
    return "\n".join(lines) + "\n"


def main(argv):
    if len(argv) < 3 or argv[1] != "integrate":
        print("usage: index_pipeline.py integrate input.json [--out-json PATH] "
              "[--out-md PATH] [--now EPOCH]", file=sys.stderr)
        return 2
    with open(argv[2], encoding="utf-8") as f:
        data = json.load(f)
    args = argv[3:]
    now = None
    out_json = out_md = None
    i = 0
    while i < len(args):
        if args[i] == "--now":
            now = float(args[i + 1]); i += 2
        elif args[i] == "--out-json":
            out_json = args[i + 1]; i += 2
        elif args[i] == "--out-md":
            out_md = args[i + 1]; i += 2
        else:
            print(f"unknown option: {args[i]}", file=sys.stderr)
            return 2
    record, problems = integrate(data, now=now)
    if problems:
        for field, msg in problems:
            print(f"{field}: {msg}", file=sys.stderr)
        return 2
    if out_json:
        with open(out_json, "w", encoding="utf-8") as f:
            json.dump(record, f, ensure_ascii=False, indent=1)
    form = render_form(record, now=now)
    if out_md:
        with open(out_md, "w", encoding="utf-8") as f:
            f.write(form)
    print(form, end="")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
