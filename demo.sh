#!/usr/bin/env bash
# Runs a 5-node cluster: a deposit, a payment, a retry, a refused overdraft, and
# then the leader is killed.
set -euo pipefail
cd "$(dirname "$0")"

nodes="1 2 3 4 5"
base=${PORT:-19000}
work=$(mktemp -d)
pids=(0 0 0 0 0 0) # by node ID; 0 is unused

stop() {
  if [[ "${pids[$1]}" != 0 ]]; then
    kill -9 "${pids[$1]}" 2>/dev/null || true
    wait "${pids[$1]}" 2>/dev/null || true
    pids[$1]=0
  fi
}
trap 'for id in $nodes; do stop $id; done; rm -rf "$work"' EXIT

peers=
for id in $nodes; do peers+="${peers:+,}$id=127.0.0.1:$((base + id))"; done

start() {
  "$work/ledgerd" -id "$1" -peers "$peers" -data "$work/node$1" 2>>"$work/log" &
  pids[$1]=$!
}

# Prints the ID of the leader, once every running node names the same one.
find_leader() {
  for _ in $(seq 200); do
    local seen="" same=yes
    for id in $nodes; do
      [[ "${pids[$id]}" == 0 ]] && continue
      local leader
      leader=$(curl -s "http://127.0.0.1:$((base + id))/status" | sed -n 's/.*"leader":\([0-9]*\).*/\1/p')
      [[ -z "$leader" || "$leader" == 0 || "${pids[${leader:-0}]}" == 0 ]] && same=no
      [[ -n "$seen" && "$seen" != "$leader" ]] && same=no
      seen=$leader
    done
    if [[ $same == yes ]]; then echo "$seen"; return; fi
    sleep 0.1
  done
  echo "no leader:" >&2; cat "$work/log" >&2; exit 1
}

say()  { printf '\n%s\n' "$1"; }
post() { curl -sL -w '  HTTP %{http_code}\n' -d "$2" "$url$1" | paste -sd ' ' -; }
get()  { curl -sL "$url$1"; }

# pay ID FROM TO AMOUNT
pay() {
  post /transactions "{\"id\":\"$1\",\"entries\":[
    {\"account\":\"$2\",\"side\":\"debit\",\"amount\":$4},
    {\"account\":\"$3\",\"side\":\"credit\",\"amount\":$4}]}"
}

go build -o "$work/ledgerd" ./cmd/ledgerd
for id in $nodes; do start "$id"; done
leader=$(find_leader)
# Talk to a follower. It redirects to the leader, and curl -L follows.
follower=$((leader % 5 + 1))
url="http://127.0.0.1:$((base + follower))"
say "Node $leader is the leader. All requests go to node $follower."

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

say "Kill the leader, node $leader, with SIGKILL"
stop "$leader"
old=$leader
leader=$(find_leader)
echo "Node $leader is the new leader."

say "Balances are the same, and the retry is still recognised"
get /accounts/bank; get /accounts/alice; get /accounts/bob
pay payment-1 alice bob 300

say "Bob pays alice 50 while node $old is down"
pay payment-3 bob alice 50

say "Start node $old again. Every node ends with the same ledger:"
start "$old"
for _ in $(seq 100); do
  digests=$(for id in $nodes; do curl -s "http://127.0.0.1:$((base + id))/check" || true; done)
  if [[ $(grep -c '"ok":true.*"transactions":3,' <<<"$digests") == 5 ]]; then break; fi
  sleep 0.1
done
echo "$digests"
[[ $(sort -u <<<"$digests" | wc -l) -eq 1 ]] || { echo "nodes differ" >&2; exit 1; }
