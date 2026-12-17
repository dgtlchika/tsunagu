# クイックスタート

手持ちの端末を tsunagu のワーカーとして参加させ、最初のジョブが完了する
までの手順です。サーバー・ワーカーとも Python 標準ライブラリのみで動き、
追加パッケージのインストールは要りません。

前提: Python 3.10 以上（SQLite 3.35 以上。Python 3.12 なら同梱の SQLite
で問題ありません）。

## 手順（5ステップ）

### 1. リポジトリを取得する

```bash
git clone https://github.com/dgtlchika/tsunagu.git
cd tsunagu
```

### 2. サーバーを起動し、ワーカーを登録する

ワーカーの登録は、サーバーの環境変数 `QUEUE_WORKERS` で行います
（コードの編集は不要です）。書式は `"ワーカー名=kind1,kind2;..."` で、
ここでは動作確認用のサンプル kind `echo` を扱うワーカーを1体登録します。

```bash
export QUEUE_DB="$PWD/queue.db"
export QUEUE_TOKEN="your-secret-token"   # 作業用トークン（自分の値にする）
export QUEUE_PORT=8790
export QUEUE_WORKERS="my-worker-01=echo"
python3 v2/queue_server_v2.py &
curl http://127.0.0.1:8790/health
```

`/health` が `{"ok": true, ...}` を返せばサーバーは起動しています。

登録の意味:

- `QUEUE_WORKERS` で登録したワーカーは、担当 kind のフェイルオーバー順序
  （KIND_ORDER）の末尾に入ります。新規参加者は最後尾が既定です。
- 未登録のワーカー名での claim は 403 で拒否されます。

### 3. ワーカーを設定する

```bash
cp worker/worker.env.example worker/worker.env
```

`worker/worker.env` の次の3つを自分の環境の値に書き換えます。

- `TSUNAGU_SERVER_URL` — サーバーの URL（同じマシンなら既定のまま）
- `TSUNAGU_TOKEN` — 手順2の `QUEUE_TOKEN` と同じ値
- `TSUNAGU_WORKER_NAME` — 手順2で登録したワーカー名（`my-worker-01`）

`worker.env` にはトークンが入るため、リポジトリにコミットしないで
ください。

### 4. ワーカーを起動する

```bash
python3 worker/worker_template.py
```

`worker my-worker-01 started` と表示されれば、キューへの参加が完了して
います。このプロセスが動いている間だけ、その端末がワーカーとして
仕事を受けます（Pull 型なので、端末側からサーバーへ取りに行きます。
ポート開放は要りません）。

### 5. 最初のジョブを投入して、完了を確認する

別のターミナルで:

```bash
curl -X POST http://127.0.0.1:8790/jobs \
  -H "Authorization: Bearer your-secret-token" \
  -H 'Content-Type: application/json' \
  -d '{"kind": "echo", "payload": {"text": "hello tsunagu"}, "side_effect": "read"}'
```

`{"id": 1}` のようにジョブ ID が返ります。ワーカー側のログに
`job 1 kind=echo done` と出れば処理完了です。状態は API でも確認できます。

```bash
curl http://127.0.0.1:8790/jobs/1 -H "Authorization: Bearer your-secret-token"
# {"id": 1, "kind": "echo", "status": "done", "result": {"echo": "hello tsunagu"}, ...}
```

## 次のステップ

- **既存 kind を扱う**: サーバーの登録に kind を足し
  （例: `QUEUE_WORKERS="my-worker-01=echo,summary"`）、ワーカー側では
  `worker/worker_template.py` の `HANDLERS` へ処理関数を登録します。
  テンプレート内に summary への接続例（コメント）があります。
- **自分の kind を足す**: kind 名と payload の形を決め、ワーカーに
  ハンドラを登録し、サーバーの登録に kind を含めます。サーバーの
  payload 検証（QUEUE_VALIDATION）を有効にする場合は、
  `v2/queue_server_v2.py` の `validate_payload` に契約を追加してください。
- **成績表を見る**: `tools/scorecard.py --db <DBパス>` で、ワーカーごとの
  処理件数・待ち時間・失敗率・締切遵守率を集計できます（読み取り専用）。

## トラブルシューティング

- ワーカーが `worker not registered on the server (403)` で終了する
  → `TSUNAGU_WORKER_NAME` がサーバーの `QUEUE_WORKERS` 登録と一致して
  いません。サーバーを再起動して登録を反映したかも確認してください。
- `unauthorized (401)` → `TSUNAGU_TOKEN` とサーバーの `QUEUE_TOKEN` が
  一致していません。
- ジョブが queued のまま → ワーカーが起動しているか、そのワーカーの
  登録に投入した kind が含まれているかを確認してください。
