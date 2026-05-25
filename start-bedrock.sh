#!/bin/bash
# Start a local Mofka bedrock daemon. Single source of truth for how to
# spawn bedrock — used by §2 of envs/polaris-stream.md (manual setup) and
# by run-mofa-stream-{local,pbs}.sh (auto-spawn).
#
# Usage: ./start-bedrock.sh [WORKDIR]
#   WORKDIR  default /tmp/mofka-test; holds config + data + flock + pid + log
#   ENV      conda env path, default $HOME/conda-envs/mofa-stream
#
# On success:
#   - $WORKDIR/mofka.flock.json  (group file mofka clients consume)
#   - $WORKDIR/bedrock.pid       (daemon pid, for teardown)
#   - $WORKDIR/bedrock.log       (daemon stdout/stderr)
#
# Teardown: kill "$(cat $WORKDIR/bedrock.pid)"; rm -rf "$WORKDIR"

set -euo pipefail

WORKDIR=${1:-/tmp/mofka-test}
ENV=${ENV:-$HOME/conda-envs/mofa-stream}
P=$ENV/lib
HERE=$(cd "$(dirname "$0")" && pwd)

# libyokan-server.so dlopens lmdb/leveldb — see polaris-stream.md §6.
export LD_PRELOAD="$P/liblmdb.so:$P/libleveldb.so${LD_PRELOAD:+:$LD_PRELOAD}"
export LD_LIBRARY_PATH="$P${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
export PATH="$ENV/bin:$PATH"

mkdir -p "$WORKDIR"

# ofi+tcp (not na+sm) so parsl-forked children can reopen their own Driver
# without /dev/shm contention. mercury needs an explicit IP under ofi+tcp.
BEDROCK_IP=$(getent hosts "$(hostname)" | awk '{print $1; exit}')
BEDROCK_ADDR="ofi+tcp://${BEDROCK_IP}"

python -m mochi.mofka.mofkactl config generate -a "$BEDROCK_ADDR" \
    --master-db-path-prefixes "$WORKDIR" \
    --metadata-db-path-prefixes "$WORKDIR" \
    --data-storage-path-prefixes "$WORKDIR" \
    > "$WORKDIR/bedrock-config.json"

python "$HERE/_patch-bedrock-config.py" \
    "$WORKDIR/bedrock-config.json" \
    "$WORKDIR/bedrock-config-single.json" \
    "$WORKDIR/mofka.flock.json"

"$ENV/bin/bedrock" "$BEDROCK_ADDR" -c "$WORKDIR/bedrock-config-single.json" \
    > "$WORKDIR/bedrock.log" 2>&1 &
BEDROCK_PID=$!
echo "$BEDROCK_PID" > "$WORKDIR/bedrock.pid"

for _ in $(seq 1 30); do
    [ -e "$WORKDIR/mofka.flock.json" ] && break
    sleep 0.5
done
if [ ! -e "$WORKDIR/mofka.flock.json" ]; then
    echo "bedrock failed to start; tail $WORKDIR/bedrock.log" >&2
    kill "$BEDROCK_PID" 2>/dev/null || true
    exit 1
fi

echo "bedrock pid=$BEDROCK_PID workdir=$WORKDIR addr=$BEDROCK_ADDR"
echo "  export MOFKA_GROUP_FILE=$WORKDIR/mofka.flock.json"
