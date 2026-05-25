#!/bin/bash
# Smoke-run run_parallel_workflow.py on the Polaris login node.
# See envs/polaris-stream.md §4 for backend selection and the launcher matrix.
# Backends: STREAM_ENGINE in {files (default), mofka, octopus}.
# mofka: set MOFKA_GROUP_FILE to reuse a bedrock started by start-bedrock.sh
# (§2); otherwise the common helper invokes start-bedrock.sh itself.

ENV=$HOME/conda-envs/mofa-stream
MONGO_ENV=$HOME/conda-envs/mongo
WORKDIR="$(dirname "$0")"
STREAM_ENGINE=${STREAM_ENGINE:-files}
MONGO_CPU_SET=${MONGO_CPU_SET:-0}
SIMULATION_BUDGET=${SIMULATION_BUDGET:-1}
# Tiny batches: CPU DiffLinker is single-threaded here, so this keeps each
# generation round-trip to seconds and lets the smoke stream many messages.
NUM_SAMPLES=${NUM_SAMPLES:-4}
GEN_BATCH_SIZE=${GEN_BATCH_SIZE:-4}
# Fewer parsl workers than the compute node: the login-node 256-PID cgroup is
# shared with editor/IDE sessions, so trim the worker pool to leave headroom.
export MOFA_LOCAL_MAX_WORKERS=${MOFA_LOCAL_MAX_WORKERS:-2}

source "$WORKDIR/run-mofa-stream-common.sh"
