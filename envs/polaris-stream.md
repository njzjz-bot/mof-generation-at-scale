# Polaris Diaspora Stream env

> branch: `diaspora-debug` · python 3.12 · runs on a **Polaris login node** (glibc
> 2.38, so the prebuilt mochi binaries run natively — no container).

`mofa.diaspora.DiasporaQueues` streams Colmena tasks/results over one of three
backends, selected with `--stream-engine`:

| Backend | What it is | Login node | Compute node (PBS) |
|---|---|---|---|
| `files` | on-disk per-topic logs, no daemon | ✅ | ✅ |
| `mofka` | [mochi-mofka](https://github.com/mochi-hpc) via a local bedrock daemon | ✅ full workflow | ✅ full workflow |
| `octopus` | AWS MSK Kafka via Globus tokens | ⚠️ streaming round-trip only¹ | ❌ no route to AWS² |

¹ The full octopus workflow doesn't fit the login node's 256-PID cgroup (librdkafka
spawns a broker thread per connection). The §4 round-trip test still proves octopus
end-to-end. ² Polaris compute nodes have no outbound TCP to AWS MSK (`Network is
unreachable` on port 9198), so octopus can't stream from a PBS job.

So: **use `mofka` for the full workflow; use `octopus` only for the §4 streaming
test on the login node.**

---

## 0. Login-node ground rules

Each user is in a cgroup capped at **256 PIDs**. Anything that spins up a thread
pool (mamba's solver, OpenBLAS/MKL, librdkafka) can hit `RuntimeError: can't start
new thread` or `BlockingIOError: Resource temporarily unavailable`. So:

- **Use plain `conda`, not `mamba`** (mamba's solver uses a thread pool).
- **Cap thread pools** in every shell that runs these steps:

  ```bash
  export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 NUMEXPR_NUM_THREADS=1
  export CONDA_FETCH_THREADS=1 CONDA_EXTRACT_THREADS=1
  module use /soft/modulefiles/ && module load conda
  ```

- A VSCode-remote server or extra shells share this 256-PID budget. `cat
  /sys/fs/cgroup/users/$USER/pids.current` shows current usage; if it's already
  high, close idle sessions before running the full workflow.

---

## 1. Build the env

Conda can't expand `$HOME` in channel URLs, so the mochi channel must live at the
absolute path hard-coded in
[environment-polaris-stream.yml:12](environment-polaris-stream.yml#L12)
(`/home/haochenpan/mochi-conda-packages`). If your username differs, symlink that
path or `sed`-replace the URL first.

```bash
# Stage the mochi-hpc conda channel. TAG is pinned: 2026-04-27+ releases rebuilt
# yokan against libuuid >=2.42 but not diaspora-stream-octopus, so they no longer
# co-install. Revisit when octopus bumps util-linux.
mkdir -p /home/$USER/mochi-conda-packages && cd /home/$USER/mochi-conda-packages
TAG=2026-03-30
curl -L "https://github.com/mochi-hpc/mochi-conda-packages/releases/download/$TAG/mochi-conda-channel-$TAG-linux-64-py3.12.tar.gz" \
    | tar -xz --strip-components=1          # expect: linux-64/  noarch/  channeldata.json

# Create the env (~10 min, mostly chargemol/raspa2)
cd ~/mof-generation-at-scale
conda env create --file envs/environment-polaris-stream.yml --prefix ~/conda-envs/mofa-stream
conda activate ~/conda-envs/mofa-stream
pip install ConfigSpace          # only needed by `mofkactl config generate`
```

Verify every import/dlopen the workflow needs (expect `8/8 checks passed`):

```bash
~/conda-envs/mofa-stream/bin/python tests/smoke_stream_env.py
```

---

## 2. One-time backend setup

**mofka** — start a local bedrock daemon with the helper
[`start-bedrock.sh`](../start-bedrock.sh) (runs `mofkactl config generate`, patches
the config via [`_patch-bedrock-config.py`](../_patch-bedrock-config.py) — flock→`self`,
yokan→`map` — and launches bedrock on `ofi+tcp`):

```bash
cd ~/mof-generation-at-scale
./start-bedrock.sh /tmp/mofka-test
export MOFKA_GROUP_FILE=/tmp/mofka-test/mofka.flock.json    # group file clients consume
# teardown later: kill "$(cat /tmp/mofka-test/bedrock.pid)"; rm -rf /tmp/mofka-test
```

The launchers in §4 call `start-bedrock.sh` automatically when `STREAM_ENGINE=mofka`
and `MOFKA_GROUP_FILE` is unset; export it to reuse a daemon you started by hand.

**octopus** — bootstrap Globus + AWS MSK tokens (interactive login the first time;
cached in `~/.diaspora/storage.db` afterwards):

```bash
~/conda-envs/mofa-stream/bin/python tests/smoke_octopus.py
```

Re-run this anytime to wipe leftover Kafka topics (it also rotates your AWS keys);
stale topics eventually cause `Unable to create broker thread`.

---

## 3. Streaming round-trip test — [mofa/diaspora.py](../mofa/diaspora.py)

Exercises `DiasporaQueues` end-to-end (`send_inputs → get_task → send_result →
get_result`) on all five topics. `LD_PRELOAD` pulls in lmdb/leveldb that
`libyokan-server.so` dlopens.

```bash
P=~/conda-envs/mofa-stream/lib; PY=~/conda-envs/mofa-stream/bin/python

# mofka (needs §2 bedrock + MOFKA_GROUP_FILE)
LD_PRELOAD="$P/liblmdb.so:$P/libleveldb.so" LD_LIBRARY_PATH=$P \
    $PY -u mofa/diaspora.py mofka --group-file "$MOFKA_GROUP_FILE"

# octopus (needs §2 tokens; no LD_PRELOAD)
$PY -u mofa/diaspora.py octopus
```

Expected final lines for either mode:

```
… mofa.diaspora INFO assembly: <hash> -> {'input': <hash>, 'output': <2*hash>}
… mofa.diaspora INFO RESULT: PASS (5 round-trips on <mode>)
```

(`mofa/diaspora.py` ends with `os._exit` because the Driver's C++ destructors hang
on normal interpreter shutdown. A fresh octopus topic can take >60 s to propagate —
re-run if the first try times out.)

---

## 4. Full workflow — [run_parallel_workflow.py](../run_parallel_workflow.py) launchers

Two launchers bundle the prerequisites (thread caps, `LD_PRELOAD`, mongod, redis,
auto-bedrock for mofka, process-group cleanup). Both run `--compute-config local`
(`LocalConfig`: one parsl `HighThroughputExecutor`, CPU DiffLinker).

| | Login node | Compute node (PBS) |
|---|---|---|
| `files` | `./run-mofa-stream-local.sh` | `qsub -A <proj> run-mofa-stream-pbs.sh` |
| `mofka` | `STREAM_ENGINE=mofka ./run-mofa-stream-local.sh` | `qsub -A <proj> -v PBS_STREAM_ENGINE=mofka run-mofa-stream-pbs.sh` |
| `octopus` | round-trip test only (§3) | — (no AWS route) |

- [run-mofa-stream-local.sh](../run-mofa-stream-local.sh) — login-node smoke. Tiny
  generation batches (`NUM_SAMPLES=4`) and `MOFA_LOCAL_MAX_WORKERS=2` keep it inside
  the 256-PID cap; CPU DiffLinker is single-threaded under the caps, so each
  generation round-trip is seconds, not minutes.
- [run-mofa-stream-pbs.sh](../run-mofa-stream-pbs.sh) — compute-node submission.
  Full batches, 3 workers. Defaults to `#PBS -A Diaspora`; override with `qsub -A`.
  Pass the backend via `-v PBS_STREAM_ENGINE=…` (read before `STREAM_ENGINE`, which
  `bash -le` would otherwise clobber by re-sourcing `.bash_profile`).

**Knobs** (env vars): `STREAM_ENGINE`, `MOFKA_GROUP_FILE` (reuse a bedrock),
`SIMULATION_BUDGET`, `NUM_SAMPLES`/`GEN_BATCH_SIZE`, `MONGO_CPU_SET`,
`MOFA_LOCAL_MAX_WORKERS`.

Success looks like a stream of `Requested more samples …` → `Generator task … finished`
→ `Received N … ligands …` → `Created N new MOFs` lines, ending in a graceful
shutdown (`All task submission agents have completed`) once the simulation budget is
hit. Validated on a compute node with mofka (PBS job 7170478): full pipeline
(generation → ligands → assembly → MD/MACE → cp2k) streamed over mofka, budget
reached, clean shutdown, zero `Traceback`/`ABT_ERR`/`TimeoutException`.

---

## 5. Why mofka mode is wired the way it is

mochi-mofka uses Argobots under thallium: every Driver/topic/producer/consumer call
must come from the thread that built the Driver, or it aborts with
`ABT_ERR_INV_XSTREAM` (or deadlocks). The full story — dedicated `_MofkaDispatcher`
thread, `register_at_fork`, poll-forever `timeout=None`, skip-flush — lives in
[`mofa/diaspora.py`](../mofa/diaspora.py)'s module docstring. The launcher-side
requirements (bedrock on `ofi+tcp://<ip>`, yokan on `map`) are baked into
`start-bedrock.sh`.

---

## 6. Troubleshooting

| Symptom | Cause / fix |
|---|---|
| `can't start new thread` during `conda env create` | mamba's solver vs 256-PID cap → use `conda`, set `CONDA_*_THREADS=1` (§0) |
| `OpenBLAS … pthread_create failed` | export the four `*_NUM_THREADS=1` caps (§0) |
| `BlockingIOError: Resource temporarily unavailable` / `fork: retry` in the workflow | hit the 256-PID cap → lower `MOFA_LOCAL_MAX_WORKERS`, close other sessions, or move to PBS |
| `Unable to create broker thread` (octopus) | BLAS stole the thread budget, or stale topics → apply §0 caps; re-run `tests/smoke_octopus.py` to wipe topics |
| `octopus … Network is unreachable :9198` | running octopus from a compute node — not supported; use the login node (§3) |
| bedrock: `undefined symbol: mdb_env_create` / `leveldb::WriteBatch` | `LD_PRELOAD="$P/liblmdb.so:$P/libleveldb.so"` |
| bedrock: `Yokan error: Invalid mode` on `create_topic` | yokan backend must be `map` — `start-bedrock.sh`/`_patch-bedrock-config.py` handle it |
| `ABT_ERR_INV_XSTREAM`, or mofka hangs mid-startup | a mofka call ran off the dispatcher thread — see §5 / the `mofa/diaspora.py` docstring |
| env build fails on libuuid conflict | a 2026-04-27+ mochi channel — pin `TAG=2026-03-30` (§1) |
