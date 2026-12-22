# tsunagu

## English summary

**tsunagu** is a pull-based task queue that connects scattered AI workers — paid cloud LLMs, local models, and CLI agents — into a single pipeline. Workers pull jobs whenever they are online (NAT and intermittent connections are fine), and the queue handles capability-based routing, priorities and deadlines, failure detection, and quota awareness. The exit side is strict: anything that leaves the system (posts, publishes, other writes) must pass a human approval gate — a write job whose outcome is unclear is held for human review, never retried automatically. Per-worker scorecards (throughput, latency, failure rate, deadline compliance) provide the evidence for those decisions. In production in the author's environment: 92,208 jobs submitted, 62,868 completed as of 2026-12-22. MIT licensed.


バラバラなAIワーカーを、1本のPullキューでうまく繋ぐための仕組みです。

有料AI・ローカルLLM・各種CLIエージェントなど、特性の異なるワーカーが混在する環境で、「誰が・何を・いつまでに処理するか」をキュー側で束ねます。ワーカーがジョブを取りに来る Pull 型を基本に、能力ベースの振り分け、優先度と締切、失敗の検知と再試行、残量（クォータ）を見た振り分け先の調整を目指します。

## 入口は緩く、出口は固く

tsunagu の設計思想を一文で言うと、これです。

- **入口は緩く**: ワーカーの参加は Pull 型です。手持ちの端末（VPS・自宅PC・ノートPC・スマホ）に1プロセス立てるだけで、その端末がオンラインの間だけキューの働き手になります。ポート開放は要らず、NAT の内側や断続接続の端末でも参加・離脱できます。参加の手順は [クイックスタート](docs/quickstart.md) を参照してください。
- **出口は固く**: 品質も稼働も不均一なワーカーを自律的に働かせるからこそ、外に出るもの（投稿・公開などの書き込み）は、必ず人が通す承認ゲートを通ります。書き込みジョブは、結果が分からないまま自動で再実行されることはありません。いったん保留（hold）され、承認者と理由を記録したうえで人が戻します。

そして、人が判断するための材料として、ワーカーごとの実測（処理件数・待ち時間・失敗率・締切遵守率）を成績表として残します（`tools/scorecard.py`）。


### 承認ゲートのデモ

書き込みジョブの結果が分からなくなったとき、自動で再実行せず hold（結果照合待ち）に送り、人が承認者と理由を記録して戻したものだけが実行される――その一連を、実物のサーバー／ワーカーをドライラン環境（本番DBのコピー＋別ポート）で動かして録画した再現デモです（約42秒）。本番環境の映像ではなく、「投稿」の宛先も実在のアカウントではなくローカルの記録ファイルです。台本と前提の詳細は [承認ゲート デモ](docs/approval-gate-demo.md) を参照してください。

![承認ゲートのデモ](demo/approval-gate/approval_gate_demo.gif)

## フェーズ

1. **v2設計** — 現行キューの実測データ（滞留・失敗の内訳）を土台に、次世代キューの設計を固める
2. **v2実装** — 設計に沿って自環境へ実装し、既存ワーカーを段階的に移行する
3. **実測** — 待ち時間・失敗率・稼働率を数字で取り、効果を判定する
4. **汎用化** — 特定環境への依存を取り除き、他の環境でも使える形に整える
5. **スキル版同梱** — エージェント向けスキルとして使える形も用意する
6. **公開準備** — ドキュメント整備と公開前の最終確認

## ステータス

開発中です（2026-12-22 に public 化しました）。

v2 は作者の運用環境で本番稼働しています。2026-12-22 時点の実測では、完了（done）62,868 件（内訳：生成 44,177 件／相談 8,435 件／要約 4,905 件／レビュー 4,314 件／分類 1,021 件／その他 16 件）、失敗 29,337 件、投入総数 92,208 件です。ワーカーは登録 20 件で、うち 16 件が直近 1 時間以内にハートビートを返しています。直近 7 日間の完了は 12,163 件でした。これらは「作者自身が実運用で鍛えている」ことの裏付けとして書くもので、性能や安定性の保証ではありません。汎用化フェーズとして、ワーカー参加キット（テンプレート＋クイックスタート）と成績表ツールを整備しました。

## 方針

- 設計だけを先に公開せず、実測で効果を確認してから公開する
- 現行システムを止めずに段階移行し、各ステップで戻せる状態を保つ

## リポジトリ構成

- `v2/` — v2 実装（queue_server_v2.py）とその unittest スイート。環境変数フラグで段階移行する
- `worker/` — ワーカー参加キット。`worker_template.py`（標準ライブラリのみの単一ファイル）と設定テンプレート `worker.env.example`
- `tools/` — 運用ツール。`scorecard.py` はワーカーごとの成績表を生成する（読み取り専用）
- `templates/` — 運用の型テンプレート集（同報レビュー／生成→検算→承認）。作者の運用手順を第三者が再現できる形に切り出したもの
- `docs/` — 設計文書（整理版と追補）と [クイックスタート](docs/quickstart.md)
- `demo/` — 承認ゲートのデモ素材（動画・静止画・字幕・実演スクリプト）
- `tests/` — pytest のテストケース
- `.github/workflows/ci.yml` — push / Pull Request で pytest を自動実行する CI

## テスト

```bash
pip install -r requirements-dev.txt
pytest
```

テストは v2 実装（`v2/queue_server_v2.py`）をテスト用の一時DB・トークンで起動して実行します（外部サービスは不要）。ジョブ投入→claim→result→done の一連、フェンシング照合、承認ゲート、ワーカーごとの kind 絞り込み、認証エラーを対象にしています。
