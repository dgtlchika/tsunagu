# 型：生成→検算→承認

生成ジョブの完了後に検算ジョブを派生させ、外に出る成果物は人の
承認を通ってから書き込みジョブとして実行する型です。

## 何が嬉しいか

- 下書きの生産は自動で回しつつ、外に出る前の確認を手順として
  固定できます。「生成は速く、公開は慎重に」を両立させます。
- 検算は生成とは別のワーカー（別モデル）に寄せるため、生成した
  本人の思い込みをそのまま通しにくくなります。
- 書き込みジョブは承認が記録されてから投入されます。さらに、
  書き込みの結果が分からなくなった場合（ワーカーの応答喪失など）
  は、サーバーの書き込みガードが自動再実行せず保留（hold）にし、
  復帰には承認者と理由の記録が要ります。二重実行の事故を
  手順と仕組みの両方で防ぎます。

## 前提

- `generate` と `review` を扱うワーカーが参加していること
- 書き込みガードを使う場合は、サーバーで `QUEUE_WRITE_GUARD=1`
  を有効にすること（hold からの requeue には承認者・理由が必須に
  なります。管理者トークン `QUEUE_ADMIN_TOKEN` の設定を推奨）

## 流れ

1. **生成**：生成ジョブ（`side_effect: "read"`）を投入し、完了を
   待って成果物（下書き）を得ます。
2. **検算**：生成結果を `payload.text` に埋め、生成ジョブの ID を
   `payload.parent_job_id` に入れた検算ジョブ（`kind: "review"`）を
   派生させます。観点は [verify_checklist.md](verify_checklist.md) を
   `focus` に渡します。
3. **承認ゲート**：人が検算結果を見て判断します。承認する場合は
   [approval_note_template.md](approval_note_template.md) の様式で
   承認を記録します（対象ジョブ・宛先・内容ハッシュ・承認者・
   理由・有効期限）。承認が無い間、書き込みジョブは投入されません。
4. **書き込み**：承認後に、書き込みジョブ
   （`side_effect: "write"`＋冪等キー）を投入します。
5. **結果不明のとき**：書き込みジョブが hold になったら、まず
   実際の結果を照合し、再実行してよいと判断した場合にだけ、
   承認者と理由を付けて戻します。

   ```bash
   curl -X POST http://127.0.0.1:8790/jobs/<ジョブID>/requeue \
     -H "Authorization: Bearer <管理者トークン>" \
     -H 'Content-Type: application/json' \
     -d '{"actor": "<承認者>", "reason": "<照合結果と戻す理由>"}'
   ```

   復帰はサーバーの `requeue_log` に記録されます。

## 実行スクリプト

[run_pipeline.py](run_pipeline.py) が 1〜4 を担当します
（承認は人がフラグで渡すまで止まります）。

```bash
export TSUNAGU_SERVER_URL=http://127.0.0.1:8790
export TSUNAGU_TOKEN=<作業用トークン>
# 生成→検算まで進み、承認ゲートで止まる
python3 run_pipeline.py pipeline.json
# 検算結果を確認してから、承認を記録して書き込みを実行する
python3 run_pipeline.py pipeline.json --approve-by <承認者> --approve-reason "<理由>"
```

状態は `pipeline_state-<案件ID>.json`、承認記録は
`approval_record-<案件ID>.json` に残ります。

## 正直な注記（実装済みと未実装の線引き）

- サーバー側の実装で担保されるのは、書き込みガードによる hold と、
  承認者・理由の記録つき requeue（`requeue_log`）までです。
- 承認を「ジョブ＋宛先＋内容ハッシュ＋有効期限」に結びつける仕組み
  （設計追補 D-20261207-3 の本体）は未実装です。同梱の承認記録様式と
  `run_pipeline.py` の承認記録は、その橋渡しとして投入側で承認を
  内容に結びつけるためのものです。

## ファイル

| ファイル | 役割 |
|---|---|
| `pipeline.example.json` | 生成／検算／書き込みのジョブ定義サンプル |
| `run_pipeline.py` | 生成→検算の派生と、承認ゲートつき書き込みの実行 |
| `verify_checklist.md` | 検算チェックリストの雛形 |
| `approval_note_template.md` | 承認記録の様式 |

## 作者の運用での実績

- 作者の運用環境では、生成の完了後に検算ジョブを寄せる導線が
  日常的に回っています。成績表スナップショット（2026-12-07）では、
  累計で generate 36,938件・review 87件が完了しています。
- 書き込みガード（`QUEUE_WRITE_GUARD`）と承認記録つき requeue は、
  作者の運用環境で本番有効化されています。
