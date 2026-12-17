#!/usr/bin/env python3
"""指定ジョブが目的の status になるまでポーリングする小さなヘルパー。"""
import json
import os
import sys
import time
import urllib.request

SERVER = os.environ.get("TSUNAGU_SERVER_URL", "http://127.0.0.1:8899").rstrip("/")
AUTH = os.environ.get("TSUNAGU_TOKEN", "")


def status(job_id):
    req = urllib.request.Request(f"{SERVER}/jobs/{job_id}")
    if AUTH:
        req.add_header("Authorization", f"Bearer {AUTH}")
    with urllib.request.urlopen(req, timeout=10) as res:
        return json.loads(res.read().decode())["status"]


def main():
    job_id, want = sys.argv[1], sys.argv[2]
    timeout = float(sys.argv[3]) if len(sys.argv) > 3 else 30.0
    deadline = time.time() + timeout
    while time.time() < deadline:
        if status(job_id) == want:
            return 0
        time.sleep(0.5)
    return 1


if __name__ == "__main__":
    sys.exit(main())
