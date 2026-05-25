#!/bin/bash -le
#PBS -l select=1:system=polaris
#PBS -l walltime=0:30:00
#PBS -l filesystems=home:grand:eagle
#PBS -q debug
#PBS -N mofa-stream-smoke
#PBS -A Diaspora

# Compute-node MOFA smoke run.  Submit: qsub run-mofa-stream-pbs.sh
# Backend: pass via `qsub -v PBS_STREAM_ENGINE={mofka,octopus}`. PBS_STREAM_ENGINE
# is read first because `bash -le` re-sources .bash_profile after PBS sets -v
# vars, which would otherwise clobber STREAM_ENGINE. See polaris-stream.md §8.
# mofka: the common helper invokes start-bedrock.sh (§4) on the compute node
# unless MOFKA_GROUP_FILE is already set.

ENV=$HOME/conda-envs/mofa-stream
MONGO_ENV=$HOME/conda-envs/mongo
WORKDIR="${PBS_O_WORKDIR:-$HOME/mof-generation-at-scale}"
STREAM_ENGINE=${PBS_STREAM_ENGINE:-${STREAM_ENGINE:-files}}
MONGO_CPU_SET=${MONGO_CPU_SET:-0-3}
SIMULATION_BUDGET=${SIMULATION_BUDGET:-4}
# Full batches on the GPU compute node.
NUM_SAMPLES=${NUM_SAMPLES:-32}
GEN_BATCH_SIZE=${GEN_BATCH_SIZE:-32}

source "$WORKDIR/run-mofa-stream-common.sh"
