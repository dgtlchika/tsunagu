# 承認ゲート デモ（台本とキャプション）

tsunagu の看板機能「承認ゲート」のデモです。AI ワーカーが外向きの仕事
（投稿・公開など）をしようとして、結果が分からなくなったとき、tsunagu が
自動でやり直したりせず、いったん止めて（hold）、人が承認したものだけを
通す――その流れを約42秒のターミナル実演で見せます。

- 動画（GIF）: `demo/approval-gate/approval_gate_demo.gif`
- 静止画: `demo/approval-gate/still_hold.png`（hold の瞬間）、
  `still_approval.png`（承認と監査記録）、`still_final.png`（承認された方だけ done／未承認は hold のまま）
- 字幕ファイル: `demo/approval-gate/demo_ja.srt` / `demo_en.srt`
  （MP4 版はこの字幕を焼き込んだもの。動画ファイルはリポジトリ外の配布物に同梱）
- 録画の原データ: `demo/approval-gate/demo.cast`（asciinema 形式。そのまま再生できます）

## 正直さについての注記（大事な前提）

これは**実物のコードをドライラン環境で動かした再現デモ**です。本番環境の
映像ではありません。ただし、動かしているサーバーとワーカーは演出用の
作り物ではなく、このリポジトリの実物です。

- サーバー: `v2/queue_server_v2.py`（本番稼働中と同一ファイル）
- ワーカー: `worker/worker_template.py`（参加キット）に、デモ用の
  `publish` ハンドラを足したもの（`demo/approval-gate/demo_worker.py`）
- DB: 本番キューのDBのコピー（読み取り専用のバックアップから複製）。
  冒頭の `/health` に出る done 38,027 件は本番の実績そのもの
- 本番と変えている点:
  - ポートは 8899（本番は 8790）。本番には一切触れていない
  - `CLAIM_TIMEOUT_SEC=8`（デモ用に短縮。本番は 600 秒）
  - 「投稿」の宛先は実在のアカウントではなく、ローカルの記録ファイル
    （`posted.log`）。外部への送信は行っていない
  - トークンはデモ用のダミー値

## 台本（ステージごとの解説とキャプション）

| # | 画面で起きること | キャプション（日本語） | Caption (English) |
|---|---|---|---|
| 0 | タイトルと前提の表示 | tsunagu 承認ゲートのデモ ― 実物のコードをドライラン環境で動かす再現です | The tsunagu approval gate, demoed with the real code in a dry-run sandbox |
| 1 | サーバー起動（書き込みガード有効）。/health が本番コピーの実績（done 38,027）を返す | サーバー起動。書き込みガード有効（本番DBのコピーを使用） | Server starts with the write guard on, using a copy of the production DB |
| 2 | 書き込みジョブ（kind=publish, side_effect=write）を2件投入。どちらも queued | 外向きの「投稿」ジョブを2件投入（書き込みジョブとして申告） | Two outward-facing publish jobs are submitted, declared as WRITE jobs |
| 3 | ワーカー役のスクリプトが2件とも claim して、結果を報告せず終了（沈黙）。ジョブは claimed のまま | ワーカーが2件とも claim して沈黙 ― 投稿できたか分からない状態に | A worker claims both jobs, then goes silent: the outcome is unknown |
| 4 | publisher ワーカーの poll を契機にサーバーが stale claim を回収。書き込みジョブなので自動再実行せず hold（結果照合待ち）へ。last_error に理由が残る。ワーカーは稼働中でも hold は渡されない | 書き込みガードが自動再実行せず hold（結果照合待ち）に送る | The write guard parks both in HOLD for reconciliation - no automatic re-run |
| 5 | ワーカーの作業用トークンで requeue を試す → 401（管理者トークン必須）。ワーカーは自分のジョブを自分で戻せない | ワーカーのトークンでは戻せない（401）。承認の鍵は人だけが持つ | A worker token cannot release a held job (401). Only a human holds the key |
| 6 | 人が管理者トークン＋承認者名＋理由で requeue → 200。requeue_log に「誰が・なぜ戻したか」が監査記録として残る | 人が承認者名と理由を添えて戻す ― 監査記録に残る | A human approves with a name and a reason - written to the audit log |
| 7 | 承認されたジョブAを publisher ワーカーが claim し、投稿（ドライラン先の記録ファイル）を実行して done | 承認されたジョブだけが実行され、投稿が記録される | Only the approved job runs, and the publish is recorded |
| 8 | 承認されなかったジョブBは hold のまま。締めの一文 | 承認されなかったジョブは hold のまま。外に出るのは人が通したものだけ | The unapproved job stays in HOLD. Nothing goes out unless a human lets it through |

## 再現手順（手元で動かす場合）

前提: Python 3 と curl、jq。作業ディレクトリは `/tmp/tsunagu-demo` を想定
（スクリプト内のパスはこの前提で書かれている）。

1. 本番キューのDBを読み取り専用バックアップでコピーし、
   `/tmp/tsunagu-demo/queue.db` に置く（SQLite の WAL ファイル
   `queue.db-wal` / `queue.db-shm` が残っていると古い状態が混ざるので、
   コピーし直すときは3ファイルとも消してから置く）
2. このリポジトリの `v2/queue_server_v2.py` と
   `demo/approval-gate/` のスクリプト一式を `/tmp/tsunagu-demo` に配置
   （サーバーは `repo/` サブディレクトリに置く構成）
3. `bash run_demo.sh` を実行すると、サーバー起動から締めまでが
   ターミナルに流れる（約45秒）。録画する場合は
   `asciinema rec --cols 116 --rows 30 -c "bash run_demo.sh" demo.cast`
4. GIF 化は agg、MP4 化と字幕焼き込みは ffmpeg（字幕は `make_srt.py` が
   キャスト内のステージバナー出現時刻から生成する）

## 実装の対応（どの仕組みが画面に出ているか）

- 書き込みガード: `QUEUE_WRITE_GUARD=1`。side_effect="write" のジョブは
  stale claim 回収時に queued/dead へ戻さず hold へ送る（設計追補
  D-20261207-1）
- 承認つき requeue: `POST /jobs/{id}/requeue`。管理者トークン
  （`QUEUE_ADMIN_TOKEN`）＋ actor ＋ reason が必須で、遷移と記録は
  同一トランザクションで `requeue_log` に残る（D3 最小版）
- hold の見える化: `GET /jobs/{id}` の status と last_error、
  `/metrics` の hold 集計
