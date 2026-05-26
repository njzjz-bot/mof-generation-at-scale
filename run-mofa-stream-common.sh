# Shared body sourced by run-mofa-stream-{local,pbs}.sh.
# Wrapper must define: ENV, MONGO_ENV, WORKDIR, STREAM_ENGINE,
# MONGO_CPU_SET, SIMULATION_BUDGET. MOFKA_GROUP_FILE is optional.
# See envs/polaris-stream.md §4 for backend selection and launcher matrix.

set -euo pipefail

P=$ENV/lib
MOFKA_GROUP_FILE=${MOFKA_GROUP_FILE:-}
# Parsl/HPC config passed to run_parallel_workflow.py --compute-config:
#   local                     -> every task on this node (login smoke / single GPU box)
#   polaris-stream-config.py  -> streaming generator on the login node + a GPU
#                                compute block via PBSProProvider (PolarisStreamConfig).
COMPUTE_CONFIG=${COMPUTE_CONFIG:-local}
# Generation batch size. Small on the login node (CPU DiffLinker is
# single-threaded under the thread caps below, so 32 samples take minutes);
# large on the GPU compute node. Wrappers set these.
NUM_SAMPLES=${NUM_SAMPLES:-4}
GEN_BATCH_SIZE=${GEN_BATCH_SIZE:-4}

# polaris-stream.md §0: cap every thread pool (Polaris user cgroup is ~256 PIDs).
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 \
       NUMEXPR_NUM_THREADS=1 GOTO_NUM_THREADS=1 BLIS_NUM_THREADS=1 \
       OPENBLAS_MAIN_FREE=1

# Polaris login nodes set an enormous default thread stack (ulimit -s ~300 MB).
# librdkafka (the octopus backend) spawns one broker thread per connection using
# that default stack, so a burst of them exhausts memory and pthread_create
# fails with EAGAIN ("Unable to create broker thread" -> C++ throw -> segfault),
# even with plenty of PID headroom. Cap the stack at the normal 8 MB so many
# threads fit. Harmless for torch/numpy/mofka (8 MB is the usual Linux default).
ulimit -Ss 8192 2>/dev/null || true

export MONGO_CPU_SET
export LD_PRELOAD="$P/liblmdb.so:$P/libleveldb.so"
export LD_LIBRARY_PATH="$P${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
export PATH="$MONGO_ENV/bin:$ENV/bin:$PATH"

cd "$WORKDIR"
hostname; pwd; which python
rm -rf stream

BEDROCK_PID=""
BEDROCK_DIR=""
WORKFLOW_PID=""

cleanup() {
    set +e
    # `set -m` below puts the workflow in its own process group (pgid == its
    # pid), so signalling -WORKFLOW_PID takes down python, the parsl
    # interchange/worker pools, mongod and the monitor in one shot — they all
    # inherit that group. TERM first for a graceful stop, then KILL after a
    # grace period for anything (e.g. librdkafka) that ignores TERM. Catching
    # TERM/INT (not just EXIT) means qdel and Ctrl-C clean up too.
    if [[ -n "$WORKFLOW_PID" ]]; then
        kill -TERM -- -"$WORKFLOW_PID" 2>/dev/null
        for _ in $(seq 1 10); do kill -0 -- -"$WORKFLOW_PID" 2>/dev/null || break; sleep 1; done
        kill -KILL -- -"$WORKFLOW_PID" 2>/dev/null
    fi
    [[ -n "${REDIS_PID:-}" ]] && kill "$REDIS_PID" 2>/dev/null
    [[ -n "$BEDROCK_PID" ]] && kill "$BEDROCK_PID" 2>/dev/null
    [[ -n "$BEDROCK_DIR" ]] && rm -rf "$BEDROCK_DIR"
    rm -rf stream
}
trap cleanup EXIT INT TERM

# Auto-spawn bedrock for mofka mode via start-bedrock.sh (the same helper §2
# of envs/polaris-stream.md documents). Set MOFKA_GROUP_FILE beforehand to
# reuse an externally-started bedrock and skip this block.
if [[ "$STREAM_ENGINE" == "mofka" && -z "$MOFKA_GROUP_FILE" ]]; then
    BEDROCK_DIR=/tmp/mofka-test-$$
    ENV="$ENV" ./start-bedrock.sh "$BEDROCK_DIR"
    BEDROCK_PID=$(cat "$BEDROCK_DIR/bedrock.pid")
    MOFKA_GROUP_FILE="$BEDROCK_DIR/mofka.flock.json"
fi

redis-server --bind 127.0.0.1 --port 6379 --appendonly no --logfile redis.log \
             --protected-mode no --daemonize no &
REDIS_PID=$!
sleep 1
echo "redis pid=$REDIS_PID stream_engine=$STREAM_ENGINE"

EXTRA_ARGS=()
if [[ "$STREAM_ENGINE" == "mofka" ]]; then
    EXTRA_ARGS+=(--mofka-group-file "$MOFKA_GROUP_FILE")
fi

# Job control (`set -m`) puts the backgrounded workflow in its own process
# group (pgid == $!), so cleanup() can reap the whole tree (parsl pools, mongod,
# monitor) by signalling -$WORKFLOW_PID. Backgrounded + wait so the TERM/INT
# trap fires promptly instead of being blocked in a foreground child.
set -m
python -u run_parallel_workflow.py \
    --node-path input-files/zn-paddle-pillar/node.json \
    --generator-path models/geom-300k/geom_difflinker_epoch=997_new.ckpt \
    --generator-config-path models/geom-300k/config-tf32-a100.yaml \
    --ligand-templates input-files/zn-paddle-pillar/template_*_prompt.yml \
    --retrain-freq 2 \
    --num-epochs 4 \
    --num-samples "$NUM_SAMPLES" \
    --gen-batch-size "$GEN_BATCH_SIZE" \
    --simulation-budget "$SIMULATION_BUDGET" \
    --redis-host 127.0.0.1 \
    --compute-config "$COMPUTE_CONFIG" \
    --mace-model-path ./input-files/mace/mace-mp0_medium \
    --md-timesteps 500 \
    --dft-opt-steps 2 \
    --stream-engine "$STREAM_ENGINE" \
    "${EXTRA_ARGS[@]}" &
WORKFLOW_PID=$!
wait "$WORKFLOW_PID"
