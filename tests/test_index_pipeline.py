"""指数パイプライン（Q-16/17/18）のテスト。

統合方式（小項目ごとの中央値→再計算）、判定区分の穴（片軸不足）、
根拠必須、確からしさ表示、実数の併記と補正係数の試験表示を固定する。
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "tools"))
import index_pipeline as ip  # noqa: E402

NOW = 1796700000.0


def _lane(name, scores):
    return {"lane": name, "scores": dict(scores),
            "rationale": {k: f"{name} の根拠 {k}" for k in scores}}


def _full(v=25, b=25):
    """満点寄りの内訳を作る（v/b の合計に近づける簡易版は使わず固定値）"""
    return {"V1": 8, "V2": 6, "V3": 6, "V4": 5,
            "B1": 5, "B2": 4, "B3": 4, "B4": 4, "B5": 3, "B6": 3, "B7": 2}


def _input(lanes, **kw):
    data = {"candidate_id": "cand-test-001", "title": "テスト候補",
            "source_url": "https://example.com/post/1", "lanes": lanes}
    data.update(kw)
    return data


def test_median_integration_recomputes_index():
    lanes = [
        _lane("dot", _full()),
        _lane("duet", {**_full(), "V1": 6, "B1": 3}),
        _lane("gemini", {**_full(), "V1": 7, "B1": 4}),
    ]
    record, problems = ip.integrate(_input(lanes), now=NOW)
    assert problems == []
    assert record["medians"]["V1"] == 7      # 中央値 (6,7,8)
    assert record["medians"]["B1"] == 4      # 中央値 (3,4,5)
    assert record["V"] == 24                # 7+6+6+5
    assert record["B"] == 24                # 4+4+4+4+3+3+2
    assert record["index"] == 576
    assert record["classification"] == "即実施"
    assert record["status"] == "draft"       # 承認ゲート: 正本は書き換えない
    assert record["record_hash"]


def test_two_lane_median_is_mean():
    lanes = [_lane("a", {**_full(), "V1": 8}), _lane("b", {**_full(), "V1": 6})]
    record, problems = ip.integrate(_input(lanes), now=NOW)
    assert problems == []
    assert record["medians"]["V1"] == 7.0


def test_axis_gate_hole_is_labeled():
    # 指数は 350 だが V が 14 しかない（現行ルールでは未定義だった穴）
    scores = {"V1": 8, "V2": 6, "V3": 0, "V4": 0,
              "B1": 5, "B2": 4, "B3": 4, "B4": 4, "B5": 3, "B6": 3, "B7": 2}
    record, problems = ip.integrate(_input([_lane("dot", scores)]), now=NOW)
    assert problems == []
    assert record["V"] == 14 and record["B"] == 25
    assert record["index"] == 350
    assert record["classification"] == "保留・片軸不足"


def test_missing_item_blocks_verdict():
    scores = _full()
    scores["B7"] = None  # 未確認として申告
    record, problems = ip.integrate(_input([_lane("dot", scores)]), now=NOW)
    assert problems == []
    assert record["index"] is None
    assert record["classification"] == "保留・根拠不足"
    assert record["confidence"]["missing_items"] == ["B7"]


def test_rationale_required():
    lane = _lane("dot", _full())
    del lane["rationale"]["V1"]
    record, problems = ip.integrate(_input([lane]), now=NOW)
    assert record is None
    assert any("rationale" in msg for _, msg in problems)


def test_out_of_range_rejected():
    lane = _lane("dot", {**_full(), "V1": 9})  # V1 の上限は 8
    record, problems = ip.integrate(_input([lane]), now=NOW)
    assert record is None
    assert any("V1" in msg for _, msg in problems)


def test_lane_disagreement_flagged():
    low = {"V1": 2, "V2": 1, "V3": 1, "V4": 1,
           "B1": 1, "B2": 1, "B3": 1, "B4": 1, "B5": 1, "B6": 1, "B7": 0}
    lanes = [_lane("dot", _full()), _lane("duet", _full()), _lane("gemini", low)]
    record, problems = ip.integrate(_input(lanes), now=NOW)
    assert problems == []
    assert record["lane_verdicts"]["gemini"] == "却下"
    assert record["disagreement"] is True


def test_safety_first_flag():
    scores = {**_full(), "V4": 1}
    record, _ = ip.integrate(_input([_lane("dot", scores)]), now=NOW)
    assert record["safety_first"] is True


def test_actuals_derived_and_unconfirmed():
    actuals = {"views": 100000, "elapsed_hours": 10, "likes": 500,
               "reposts": 50, "quotes": 10, "bookmarks": 100,
               "author_baseline_views": 50000, "appearance_tier": "中"}
    record, _ = ip.integrate(_input([_lane("dot", _full())], actuals=actuals), now=NOW)
    a = record["actuals"]
    assert a["velocity_per_hour"] == 10000
    assert a["baseline_ratio"] == 2.0
    assert a["repost_rate"] == 0.0005
    assert a["quote_ratio"] == 0.2
    assert a["bookmark_ratio"] == 0.2
    assert record["unconfirmed_actuals"] == []


def test_trial_coefficient_display_only():
    actuals = {"views": 100000, "author_baseline_views": 50000}
    record, _ = ip.integrate(_input([_lane("dot", _full())], actuals=actuals), now=NOW)
    assert record["trial_coefficient"] == 1.12   # 平常比 2.0 の帯
    assert record["adjusted_B_trial"] == 25      # 25 に上限
    assert record["B"] == 25 and record["index"] == 625  # 公式指数は不変
    # 材料が無ければ未確認
    assert ip.trial_coefficient({}) == (None, None)
    assert ip.trial_coefficient({"views": 100}) == (None, None)


def test_render_form_contents():
    record, _ = ip.integrate(_input([_lane("dot", _full())]), now=NOW)
    form = ip.render_form(record, now=NOW)
    assert "判定: **即実施**" in form
    assert "判定の有効期限" in form
    assert "確からしさ" in form
    assert "実数の併記" in form
    # 期限切れは再採点が必要と表示される
    form2 = ip.render_form(record, now=NOW + 73 * 3600)
    assert "有効期限を過ぎている" in form2


def test_hash_stable_for_same_input():
    data = _input([_lane("dot", _full())])
    r1, _ = ip.integrate(data, now=NOW)
    r2, _ = ip.integrate(data, now=NOW)
    assert r1["record_hash"] == r2["record_hash"]
