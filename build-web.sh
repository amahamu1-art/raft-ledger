#!/usr/bin/env bash
# Builds the website in web/. Run it after changing Go code or the page, and
# commit the result: Vercel only serves the files and does not run Go.
#
#   ./build-web.sh          build
#   ./build-web.sh serve    build, then serve on http://127.0.0.1:8081
set -euo pipefail
cd "$(dirname "$0")"

mkdir -p web
GOOS=js GOARCH=wasm go build -trimpath -buildvcs=false -ldflags="-s -w" -o web/demo.wasm ./cmd/webdemo
cp "$(go env GOROOT)/lib/wasm/wasm_exec.js" web/wasm_exec.js
chmod 644 web/wasm_exec.js web/demo.wasm

# The same page as the local dashboard, switched to browser mode.
sed -e 's|<html lang="en">|<html lang="en" data-mode="browser">|' \
    -e 's|<title>.*</title>|<title>raft-ledger: a Raft cluster in your browser</title>|' \
    -e 's|^<script type="module">|<script src="wasm_exec.js"></script>\n&|' \
    internal/dashboard/index.html > web/index.html
grep -q 'data-mode="browser"' web/index.html
grep -q 'wasm_exec.js' web/index.html
ls -l web

if [[ "${1:-}" == serve ]]; then
  echo "http://127.0.0.1:8081"
  python3 -m http.server 8081 --bind 127.0.0.1 --directory web
fi
