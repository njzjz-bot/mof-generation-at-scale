#!/bin/bash
# Diaspora-stream MOFA run, octopus2-style split topology.
#
# Run this ON THE POLARIS LOGIN NODE (NOT via qsub):
#     STREAM_ENGINE=octopus ./run-mofa-stream-pbs.sh
#     STREAM_ENGINE=mofka   ./run-mofa-stream-pbs.sh
#
# The controller (MOFAThinker + ParslTaskServer + DiasporaQueues, and the mofka
# bedrock for STREAM_ENGINE=mofka) stays on the login node so the queue backend
# is reachable (octopus -> AWS MSK, mofka -> local bedrock). Parsl's
# PBSProProvider then submits its own GPU job; only the heavy non-streaming sim
# tasks (MD/DFT/RASPA/ligands/assembly) run on the compute block, and their
# results are published to the queue by the LOGIN task server -- so no compute
# process ever opens a backend connection. The streaming DiffLinker generator is
# pinned to the login node because it pushes to the queue from the worker.
# See PolarisStreamConfig in mofa/hpc/config.py and envs/polaris-stream.md §4.

ENV=$HOME/conda-envs/mofa-stream
MONGO_ENV=$HOME/conda-envs/mongo
WORKDIR="$(cd "$(dirname "$0")" && pwd)"
STREAM_ENGINE=${STREAM_ENGINE:-files}
MONGO_CPU_SET=${MONGO_CPU_SET:-0-3}
SIMULATION_BUDGET=${SIMULATION_BUDGET:-8}
# Generation runs on the login-node CPU (single-threaded under the OMP caps),
# so keep batches small -- this still streams plenty of ligands to exercise the
# assembly -> MD -> DFT pipeline that runs on the compute block.
NUM_SAMPLES=${NUM_SAMPLES:-4}
GEN_BATCH_SIZE=${GEN_BATCH_SIZE:-4}

# Use the split login+compute config (PolarisStreamConfig via load_variable).
COMPUTE_CONFIG=${COMPUTE_CONFIG:-polaris-stream-config.py}

# PBS knobs read by PolarisStreamConfig.make_parsl_config (the compute block).
export MOFA_PBS_ACCOUNT=${MOFA_PBS_ACCOUNT:-Diaspora}
export MOFA_PBS_QUEUE=${MOFA_PBS_QUEUE:-debug}
export MOFA_PBS_WALLTIME=${MOFA_PBS_WALLTIME:-0:30:00}
export MOFA_PBS_FILESYSTEMS=${MOFA_PBS_FILESYSTEMS:-home:eagle:grand}
export MOFA_PBS_SELECT=${MOFA_PBS_SELECT:-ngpus=4}
export MOFA_PBS_NODES=${MOFA_PBS_NODES:-1}
# Conda env + workdir the compute workers source, and the login-node address
# they dial to reach the interchange (defaults to address_by_hostname()).
export MOFA_WORKER_ENV=${MOFA_WORKER_ENV:-$ENV}
export MOFA_WORKER_WORKDIR=${MOFA_WORKER_WORKDIR:-$WORKDIR}
export MOFA_INTERCHANGE_ADDRESS=${MOFA_INTERCHANGE_ADDRESS:-$(getent hosts "$(hostname)" | awk '{print $1; exit}')}

source "$WORKDIR/run-mofa-stream-common.sh"
