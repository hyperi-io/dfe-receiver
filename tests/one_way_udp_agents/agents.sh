#!/bin/sh
# Project:   dfe-receiver
# File:      tests/one_way_udp_agents/agents.sh
# Purpose:   Run AGENTS agents and write numbered lines to each
# Language:  POSIX sh
#
# License:   BUSL-1.1
# Copyright: (c) 2026 HYPERI PTY LIMITED

# Runs AGENTS agents, writes LINES_EACH numbered lines to each, 10 a second, and stops them.
# Exits 1 where an agent did not last until then and stop cleanly.
set -u
i=0
pids=
while [ $i -lt "$AGENTS" ]; do
	mkdir -p /a/$i
	: >/a/$i/n.log
	# With no heartbeat an agent sends its lines and one start record.
	cat >/a/$i/agent.yaml <<Y
state_dir: /a/$i/state
pipeline: { heartbeat_secs: 0 }
sources:
  - { type: file, name: numbers, paths: [/a/$i/n.log], start: oldest }
sink: { type: udp, address: "127.0.0.1:7400", delivery: none }
Y
	chmod 600 /a/$i/agent.yaml
	/hyperi-agent run -c /a/$i/agent.yaml >/a/$i/out 2>&1 &
	pids="$pids $!"
	i=$((i + 1))
done
sleep 2
# The first arm holds its lines back until every sender is heard and packets are being lost.
tries=600
while [ ! -e /work/go ] && [ $tries -gt 0 ]; do
	tries=$((tries - 1))
	sleep 0.1
done
n=0
while [ $n -lt "$LINES_EACH" ]; do
	i=0
	while [ $i -lt "$AGENTS" ]; do
		echo "$ARM a=$i n=$n end" >>/a/$i/n.log
		i=$((i + 1))
	done
	n=$((n + 1))
	sleep 0.1
done
echo written
sleep 6
# shellcheck disable=SC2086 # one pid a word
kill -TERM $pids
failed=0
i=0
for pid in $pids; do
	wait "$pid"
	status=$?
	if [ $status -ne 0 ]; then
		echo "agent $i exited $status"
		tail -n 5 /a/$i/out
		failed=1
	fi
	i=$((i + 1))
done
exit $failed
