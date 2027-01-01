#!/usr/bin/env bash
# Project:   dfe-receiver
# File:      tests/one_way_udp_agents/run.sh
# Purpose:   50 hyperi-agents over one-way UDP into this receiver and on to a Kafka topic
# Language:  Bash
#
# License:   BUSL-1.1
# Copyright: (c) 2026 HYPERI PTY LIMITED
#
# Usage: run.sh <compose project name> <receiver image>
# Arm `loss`: with packets lost on the way, each record sent is in the topic or in
# udp_records_lost_total. Arm `restart`: after a restart records are delivered again, none is
# repeated, and the senders already under way are counted, as joined late or by what they had sent
# before. That lost count takes in what the old process delivered, so nothing is checked against it.
# LOSS is the share of packets lost, in percent. Repair covers 5, and the arm has to lose something.
# It starts once every sender was heard and ends before they stop.

set -euo pipefail

project="${1:?usage: run.sh <compose project name> <receiver image>}"
export RECEIVER_IMAGE="${2:?usage: run.sh <compose project name> <receiver image>}"
export ALPINE="alpine:3.24@sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf"
# Not LINES, which bash resets to the terminal's height.
export AGENTS=50 LINES_EACH=100
loss="${LOSS:-50}"

# renovate: datasource=github-releases depName=hyperi-io/hyperi-agent
version=0.6.2
case "$(uname -m)" in
x86_64) arch=x86_64 sum=d2364df43ec5b522a34562c9b91e354abc4b7cbc3df7cfd86806cbdb5f2d0350614421455dd4f10b1491ce4f2a01126a ;;
aarch64) arch=aarch64 sum=ba09c800952b4d8451afcb5797f077e4fa219c3f79941d5d92390a6c9d3b896e30c315261258f517ddcc9dae3406b203 ;;
*) echo "no hyperi-agent build for $(uname -m)" >&2 && exit 1 ;;
esac

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
WORK="$(mktemp -d)"
export WORK
compose() { docker compose --project-name "${project}" --file "${here}/compose.yaml" --profile agents "$@"; }
finish() {
	local code=$?
	if ((code != 0)); then
		tail -n 20 "${WORK}/up.log" "${WORK}/agents.log" >&2 || true
		compose exec -T link wget -qO- http://127.0.0.1:9090/metrics | grep '^udp_' >&2 || true
		compose logs --no-color --tail 40 receiver >&2 || true
		[[ -z "${KEEP:-}" ]] || cp "${WORK}/topic.ndjson" "${KEEP}" || true
	fi
	compose down --volumes --timeout 0 >/dev/null 2>&1 || true
	rm -rf "${WORK}"
	exit "${code}"
}
trap finish EXIT
trap 'exit 130' INT TERM

tarball="hyperi-agent-${version}-linux-${arch}.tar.gz"
curl -fsSL --retry 3 -o "${WORK}/${tarball}" "https://github.com/hyperi-io/hyperi-agent/releases/download/v${version}/${tarball}"
echo "${sum}  ${WORK}/${tarball}" | sha384sum --check --quiet
tar -xzf "${WORK}/${tarball}" -C "${WORK}" ./hyperi-agent
cat >"${WORK}/receiver.yaml" <<'Y'
server: { auth: { mode: none } }
kafka: { brokers: ["127.0.0.1:9092"], client_id: one-way-udp-agents }
one_way_udp: { enabled: true, listen: { address: "0.0.0.0:7400" } }
Y
chmod 755 "${WORK}"
chmod 644 "${WORK}/receiver.yaml"

fail() {
	echo "FAILED: $*" >&2
	exit 1
}
# The sum of a counter's series, 0 where the receiver has none.
counter() {
	compose exec -T link wget -qO- http://127.0.0.1:9090/metrics | awk -v name="$1" '$1 ~ "^" name "({|$)" {sum += $NF} END {printf "%d\n", sum}'
}
# Runs a command each second until it succeeds, for up to a number of seconds.
within() {
	local seconds="$1"
	shift
	until "$@"; do
		((seconds-- > 0)) || return 1
		sleep 1
	done
}
# Whether the receiver has started listening this many times.
has_listened() { (($(compose logs --no-color receiver | grep -c 'One-way UDP listener started') >= $1)); }
# errexit is off inside `within`, so a failed read of the topic has to stop the count itself.
delivered() {
	compose exec -T broker rpk topic consume main_land --offset :end --format '%v\n' >"${WORK}/topic.ndjson" &&
		python3 "${here}/count.py" "$1" <"${WORK}/topic.ndjson"
}

set_loss() { compose exec -T link tc qdisc change dev lo parent 1:3 handle 30: netem limit 100000 loss "$1%"; }

compose up --detach --wait link broker >"${WORK}/up.log" 2>&1
compose exec -T link sh -c "
	tc qdisc add dev lo root handle 1: prio bands 3 priomap 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0
	tc qdisc add dev lo parent 1:3 handle 30: netem limit 100000 loss 0%
	tc filter add dev lo parent 1: protocol ip prio 1 u32 match ip dport 7400 0xffff flowid 1:3"
compose exec -T broker rpk topic create main_land >/dev/null
compose up --detach receiver >>"${WORK}/up.log" 2>&1
within 30 has_listened 1 || fail "the receiver never listened"

sent=$((AGENTS * (LINES_EACH + 1)))
compose run --rm -T -e ARM=loss agents >"${WORK}/agents.log" 2>&1 &
agents=$!
# A session first heard by a heartbeat counts none of the records sent before it.
are_heard() { (($(counter udp_sessions) == AGENTS)); }
within 30 are_heard || fail "loss: not every agent was heard"
set_loss "${loss}"
touch "${WORK}/go"
is_written() { grep -q '^written' "${WORK}/agents.log"; }
within 60 is_written || fail "loss: the agents never wrote their lines"
# Nor can it count a last message where every heartbeat after that is lost too.
set_loss 0
wait "${agents}" || fail "loss: an agent failed"
records=0 lost=0
is_whole() {
	read -r lines starts repeated < <(delivered loss) || return 1
	records=$((lines + starts))
	lost="$(counter udp_records_lost_total)"
	((records + lost == sent))
}
within 20 is_whole || fail "loss: ${sent} sent, ${records} delivered and ${lost} counted lost"
((repeated == 0)) || fail "loss: ${repeated} repeated"
((lost > 0)) || fail "loss: nothing was lost at ${loss}%, so the count wasn't tested"
echo "loss ${loss}%: ${sent} sent = ${records} delivered + ${lost} counted lost"

before="$(counter udp_messages_total)"
export LINES_EACH=400
compose run --rm -T -e ARM=restart agents >"${WORK}/agents.log" 2>&1 &
agents=$!
is_under_way() { (($(counter udp_messages_total) - before >= AGENTS * 2)); }
within 40 is_under_way || fail "restart: the agents sent too little to restart on"
compose stop receiver >>"${WORK}/up.log" 2>&1
# What the old process delivered, none of which can stand for the new one.
read -r stopped _ _ < <(delivered restart) || fail "restart: the topic couldn't be read"
compose start receiver >>"${WORK}/up.log" 2>&1
within 30 has_listened 2 || fail "restart: the receiver never came back"
# The restart tests nothing where every line was written before it. Losing none of them is allowed.
! is_written || fail "restart: the agents had finished before the receiver came back"
wait "${agents}" || fail "restart: an agent failed"
is_resumed() {
	read -r lines _ repeated < <(delivered restart) || return 1
	((lines > stopped))
}
within 20 is_resumed || fail "restart: nothing was delivered after the restart"
late="$(counter udp_sessions_joined_late_total)"
((repeated == 0)) || fail "restart: ${repeated} repeated"
lost="$(counter udp_records_lost_total)"
((late + lost > 0)) || fail "restart: the senders already under way are counted nowhere"
echo "restart: ${lines} of $((AGENTS * LINES_EACH)) lines delivered, none repeated, ${late} of ${AGENTS} sessions joined late, ${lost} records counted lost"
