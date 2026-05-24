#!/bin/bash
# Smoke-run run_parallel_workflow.py on the Polaris login node using the
# mofa-stream conda env. Brings up redis + mongo + the workflow, then tears
# them down on exit. See envs/polaris-stream.md for env construction.
#
# Backend selection:
#   STREAM_ENGINE=files    (default) — on-disk per-topic logs under ./stream
#   STREAM_ENGINE=mofka              — auto-spawns a bedrock daemon under
#                                      /tmp/mofka-test unless MOFKA_GROUP_FILE
#                                      already points at one (polaris-stream.md §4)
#   STREAM_ENGINE=octopus            — AWS MSK via cached Globus tokens at
#                                      ~/.diaspora/storage.db (polaris-stream.md §5)

set -euo pipefail

ENV=$HOME/conda-envs/mofa-stream
MONGO_ENV=$HOME/conda-envs/mongo
P=$ENV/lib
STREAM_ENGINE=${STREAM_ENGINE:-files}
MOFKA_GROUP_FILE=${MOFKA_GROUP_FILE:-}

# Per envs/polaris-stream.md §0: cap every thread pool. Polaris login nodes
# put each user in a ~256-PID cgroup so unbounded BLAS/OMP/rdkafka workers
# starve the workflow's own threads.
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 \
       NUMEXPR_NUM_THREADS=1 GOTO_NUM_THREADS=1 BLIS_NUM_THREADS=1 \
       OPENBLAS_MAIN_FREE=1

# Pin mongod to a single CPU on the login node so its internal thread
# pools stay small (run_parallel_workflow.py honors MONGO_CPU_SET).
export MONGO_CPU_SET=${MONGO_CPU_SET:-0}

# libyokan-server.so dlopens lmdb/leveldb without DT_NEEDED; LD_PRELOAD them.
# Required for mofka (bedrock loads yokan) and harmless otherwise.
export LD_PRELOAD="$P/liblmdb.so:$P/libleveldb.so"
export LD_LIBRARY_PATH="$P${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"

# mongod lives in a sibling env to avoid the openssl/icu conflict that
# blocks installing mongodb-server alongside mochi-margo.
export PATH="$MONGO_ENV/bin:$ENV/bin:$PATH"

cd "$(dirname "$0")"

BEDROCK_PID=""
BEDROCK_DIR=""

cleanup() {
    set +e
    [[ -n "${REDIS_PID:-}" ]] && kill "$REDIS_PID" 2>/dev/null
    [[ -n "$BEDROCK_PID" ]] && kill "$BEDROCK_PID" 2>/dev/null
    pkill -f 'mongod --dbpath' 2>/dev/null
    [[ -n "$BEDROCK_DIR" ]] && rm -rf "$BEDROCK_DIR"
    rm -rf stream  # DiasporaQueues "files" backend's per-run scratch
}
trap cleanup EXIT

# Auto-spawn a bedrock daemon for mofka mode if the caller didn't pass one.
# Uses ofi+tcp (not na+sm) so the workflow's fork()ed Colmena task server
# subprocess can reopen its own Driver without contending on a shared-mem
# region. mercury needs an explicit IP for ofi+tcp (na_ip_pref_addr can't
# auto-pick one inside bedrock), so we resolve the host's primary address.
if [[ "$STREAM_ENGINE" == "mofka" && -z "$MOFKA_GROUP_FILE" ]]; then
    BEDROCK_DIR=/tmp/mofka-test-$$
    mkdir -p "$BEDROCK_DIR"
    BEDROCK_IP=$(getent hosts "$(hostname)" | awk '{print $1; exit}')
    BEDROCK_ADDR="ofi+tcp://${BEDROCK_IP}"
    python -m mochi.mofka.mofkactl config generate -a "$BEDROCK_ADDR" \
        --master-db-path-prefixes "$BEDROCK_DIR" \
        --metadata-db-path-prefixes "$BEDROCK_DIR" \
        --data-storage-path-prefixes "$BEDROCK_DIR" \
        > "$BEDROCK_DIR/bedrock-config.json"
    python -c "
import json
cfgs = json.load(open('$BEDROCK_DIR/bedrock-config.json'))
cfg = cfgs[0]
for p in cfg['providers']:
    if p['type'] == 'flock':
        p['config']['bootstrap'] = 'self'
        # Absolute path so the flock file lands in BEDROCK_DIR regardless
        # of what CWD bedrock was launched from (launcher stays in project root).
        p['config']['file'] = '$BEDROCK_DIR/mofka.flock.json'
    if p['type'] == 'yokan':
        # mofkactl defaults to leveldb / unqlite backends which reject the
        # put_direct mode mofka 0.8.2 uses for create_topic (yokan error
        # 'mode not supported by database'). The upstream aps-mini-app
        # configure-mofka.sh uses 'map' or 'rocksdb'; we pick 'map' since
        # the data is ephemeral within a single run.
        p['config']['database'] = {'type': 'map', 'config': {}}
json.dump(cfg, open('$BEDROCK_DIR/bedrock-config-single.json','w'), indent=2)
"
    "$ENV/bin/bedrock" "$BEDROCK_ADDR" -c "$BEDROCK_DIR/bedrock-config-single.json" \
        > "$BEDROCK_DIR/bedrock.log" 2>&1 &
    BEDROCK_PID=$!
    # Wait for the flock file to appear (group file the client opens)
    for _ in $(seq 1 30); do
        [[ -e "$BEDROCK_DIR/mofka.flock.json" ]] && break
        sleep 0.5
    done
    if [[ ! -e "$BEDROCK_DIR/mofka.flock.json" ]]; then
        echo "bedrock failed to start; tail $BEDROCK_DIR/bedrock.log" >&2
        exit 1
    fi
    MOFKA_GROUP_FILE="$BEDROCK_DIR/mofka.flock.json"
    echo "bedrock pid=$BEDROCK_PID group=$MOFKA_GROUP_FILE"
fi

# DiasporaQueues "files" backend stores per-topic event files in CWD/stream;
# stale dirs from a previous run will replay old messages, so wipe.
rm -rf stream

# Redis is needed by proxystore even though we're not using RedisQueues here.
redis-server --bind 127.0.0.1 --port 6379 --appendonly no --logfile redis.log \
             --protected-mode no --daemonize no &
REDIS_PID=$!
sleep 1
echo "redis pid=$REDIS_PID stream_engine=$STREAM_ENGINE"

EXTRA_ARGS=()
if [[ "$STREAM_ENGINE" == "mofka" ]]; then
    EXTRA_ARGS+=(--mofka-group-file "$MOFKA_GROUP_FILE")
fi

python -u run_parallel_workflow.py \
    --node-path input-files/zn-paddle-pillar/node.json \
    --generator-path models/geom-300k/geom_difflinker_epoch=997_new.ckpt \
    --generator-config-path models/geom-300k/config-tf32-a100.yaml \
    --ligand-templates input-files/zn-paddle-pillar/template_*_prompt.yml \
    --retrain-freq 2 \
    --num-epochs 4 \
    --num-samples 32 \
    --gen-batch-size 32 \
    --simulation-budget 1 \
    --redis-host 127.0.0.1 \
    --compute-config local \
    --mace-model-path ./input-files/mace/mace-mp0_medium \
    --md-timesteps 500 \
    --dft-opt-steps 2 \
    --stream-engine "$STREAM_ENGINE" \
    "${EXTRA_ARGS[@]}"
