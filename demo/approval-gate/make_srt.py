#!/usr/bin/env python3
"""demo.cast からステージバナーの出現時刻を探し、SRT（日英）を生成する。"""
import json
import re
import sys

CAST = "/tmp/tsunagu-demo/demo.cast"

STAGES = [
    ("tsunagu approval gate demo",
     "tsunagu 承認ゲートのデモ ― 実物のコードをドライラン環境で動かす再現です",
     "The tsunagu approval gate, demoed with the real code in a dry-run sandbox"),
    ("1. start the server",
     "サーバー起動。書き込みガード有効（本番DBのコピーを使用）",
     "Server starts with the write guard on, using a copy of the production DB"),
    ("2. submit two WRITE jobs",
     "外向きの「投稿」ジョブを2件投入（書き込みジョブとして申告）",
     "Two outward-facing publish jobs are submitted, declared as WRITE jobs"),
    ("3. a worker claims both jobs",
     "ワーカーが2件とも claim して沈黙 ― 投稿できたか分からない状態に",
     "A worker claims both jobs, then goes silent: the outcome is unknown"),
    ("4. the write guard parks them in HOLD",
     "書き込みガードが自動再実行せず hold（結果照合待ち）に送る",
     "The write guard parks both in HOLD for reconciliation - no automatic re-run"),
    ("5. a worker cannot release",
     "ワーカーのトークンでは戻せない（401）。承認の鍵は人だけが持つ",
     "A worker token cannot release a held job (401). Only a human holds the key"),
    ("6. a human approves",
     "人が承認者名と理由を添えて戻す ― 監査記録に残る",
     "A human approves with a name and a reason - written to the audit log"),
    ("7. only the approved job runs",
     "承認されたジョブだけが実行され、投稿が記録される",
     "Only the approved job runs, and the publish is recorded"),
    ("8. the unapproved job stays parked",
     "承認されなかったジョブは hold のまま。外に出るのは人が通したものだけ",
     "The unapproved job stays in HOLD. Nothing goes out unless a human lets it through"),
]

ANSI = re.compile(r"\x1b\[[0-9;?]*[a-zA-Z]|\x1b\][^\x07]*\x07|\r")


def main():
    events = []
    with open(CAST, encoding="utf-8") as f:
        header = json.loads(f.readline())
        for line in f:
            ev = json.loads(line)
            if ev[1] == "o":
                events.append((ev[0], ev[2]))
    duration = events[-1][0] if events else 0.0

    stream = ""
    marks = []  # (stage_index, time)
    pending = list(range(len(STAGES)))
    for t, data in events:
        stream += ANSI.sub("", data)
        for i in list(pending):
            if STAGES[i][0] in stream:
                marks.append((i, t))
                pending.remove(i)
    marks.sort()
    if pending:
        print(f"WARNING: stages not found: {pending}", file=sys.stderr)
    print(f"duration={duration:.2f}s marks={[(i, round(t, 2)) for i, t in marks]}")

    def ts(sec):
        h = int(sec // 3600); m = int(sec % 3600 // 60); s = sec % 60
        return f"{h:02d}:{m:02d}:{s:06.3f}".replace(".", ",")

    for lang, col in (("ja", 1), ("en", 2)):
        lines = []
        for n, (i, t) in enumerate(marks):
            end = marks[n + 1][1] if n + 1 < len(marks) else duration + 0.5
            lines.append(f"{n + 1}\n{ts(t)} --> {ts(end)}\n{STAGES[i][col]}\n")
        out = f"/tmp/tsunagu-demo/demo_{lang}.srt"
        with open(out, "w", encoding="utf-8") as f:
            f.write("\n".join(lines))
        print(f"wrote {out}")


if __name__ == "__main__":
    main()
