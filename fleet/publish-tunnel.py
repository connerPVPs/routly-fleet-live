#!/usr/bin/env python3
import base64
import json
import os
import sys
import time
import urllib.error
import urllib.request

url = sys.argv[1]
repo = os.environ.get("GITHUB_REPOSITORY", "connerPVPs/routly-fleet-live")
token = os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_TOKEN")
if not token:
    raise SystemExit("GITHUB_TOKEN required")

api = f"https://api.github.com/repos/{repo}/contents/fleet-tunnel.json"
headers = {
    "Authorization": f"Bearer {token}",
    "Accept": "application/vnd.github+json",
    "User-Agent": "routly-fleet",
    "Content-Type": "application/json",
}

sha = None
try:
    req = urllib.request.Request(api, headers=headers)
    with urllib.request.urlopen(req, timeout=20) as r:
        sha = json.load(r).get("sha")
except urllib.error.HTTPError as e:
    if e.code != 404:
        raise

payload = {
    "upstream": url,
    "updated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
}
body = {
    "message": "Update master tunnel URL",
    "content": base64.b64encode(json.dumps(payload).encode()).decode(),
}
if sha:
    body["sha"] = sha

req = urllib.request.Request(api, data=json.dumps(body).encode(), headers=headers, method="PUT")
with urllib.request.urlopen(req, timeout=30) as r:
    data = json.load(r)
print(f"published {url} -> {data['commit']['sha'][:8]}")
