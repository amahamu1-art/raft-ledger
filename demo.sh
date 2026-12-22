#!/usr/bin/env bash
# Shows a deposit, a payment, a retry, a refused overdraft, and a crash.
set -euo pipefail
cd "$(dirname "$0")"

port=${PORT:-18080}
url="http://127.0.0.1:$port"
work=$(mktemp -d)
pid=

stop() {
  if [[ -n "$pid" ]]; then
    kill -9 "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
    pid=
  fi
}
trap 'stop; rm -rf "$work"' EXIT

start() {
  "$work/ledgerd" -addr "127.0.0.1:$port" -data "$work/data" 2>>"$work/log" &
  pid=$!
  for _ in $(seq 100); do
    if ! kill -0 "$pid" 2>/dev/null; then break; fi
    if curl -s -o /dev/null "$url/check"; then return; fi
    sleep 0.1
  done
  echo "ledgerd did not start:" >&2
  cat "$work/log" >&2
  exit 1
}

say()  { printf '\n%s\n' "$1"; }
post() { curl -s -w '  HTTP %{http_code}\n' -d "$2" "$url$1" | paste -sd ' ' -; }
get()  { curl -s "$url$1"; }

# pay ID FROM TO AMOUNT
pay() {
  post /transactions "{\"id\":\"$1\",\"entries\":[
    {\"account\":\"$2\",\"side\":\"debit\",\"amount\":$4},
    {\"account\":\"$3\",\"side\":\"credit\",\"amount\":$4}]}"
}

go build -o "$work/ledgerd" ./cmd/ledgerd
start

say "Create accounts. Only the bank may go below zero."
post /accounts '{"id":"bank","allow_overdraft":true}'
post /accounts '{"id":"alice"}'
post /accounts '{"id":"bob"}'

say "Deposit 1000 to alice"
pay deposit-1 bank alice 1000

say "Alice pays bob 300"
pay payment-1 alice bob 300

say "Send the same payment again: nothing moves"
pay payment-1 alice bob 300

say "Alice tries to pay 5000: refused"
pay payment-2 alice bob 5000

say "Balances"
get /accounts/bank; get /accounts/alice; get /accounts/bob

say "Check the balances against the journal"
get /check

say "Kill the server with SIGKILL, start it again, and look at the balances"
stop
start
get /accounts/bank; get /accounts/alice; get /accounts/bob

say "The retry is still recognised after the crash"
pay payment-1 alice bob 300
get /check
