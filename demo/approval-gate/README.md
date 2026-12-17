# demo/approval-gate

承認ゲート デモの素材一式です。台本・キャプション・正直さの注記は
`docs/approval-gate-demo.md` を見てください。

| ファイル | 内容 |
|---|---|
| `approval_gate_demo.gif` | デモ動画（約42秒、1062×651、README 埋め込み用） |
| `demo.cast` | asciinema の録画原データ（ `asciinema play demo.cast` で再生可） |
| `demo_ja.srt` / `demo_en.srt` | 字幕（日英）。MP4 版はこれを焼き込んだもの |
| `still_hold.png` | 静止画: 2件とも hold になった場面 |
| `still_approval.png` | 静止画: 人の承認と requeue_log の監査記録 |
| `still_final.png` | 静止画: 承認された方だけ done、未承認は hold のまま |
| `run_demo.sh` | 実演ドライバ（サーバー起動→投入→沈黙→hold→承認→実行→対照） |
| `demo_worker.py` | `worker/worker_template.py` にデモ用 publish ハンドラを足したもの |
| `silent_claimer.py` | 「claim して結果を報告せず沈黙するワーカー」の再現 |
| `wait_status.py` | ジョブの状態遷移を待つ小さなヘルパー |
| `show_requeue_log.py` | 監査記録（requeue_log）の表示 |
| `make_srt.py` | キャストから字幕ファイルを生成する後処理 |

録画環境: ドライラン（本番DBのコピー＋ポート8899）。本番には触れていません。
