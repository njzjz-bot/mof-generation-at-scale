# Polaris Diaspora Stream env

> branch: `diaspora-debug` · date: 2026-05-22 · python: 3.12

Build a conda env for MOFA's Polaris dependencies plus the
[mochi-hpc](https://github.com/mochi-hpc) **mofka** and **octopus** backends
used by `mofa.diaspora.DiasporaQueues`. Everything below runs **on a Polaris
login node** — Polaris ships glibc 2.38, so the prebuilt mochi binaries run
natively (no container).

The mochi packages are not on conda-forge. They ship as a per-release tarball
at [mochi-hpc/mochi-conda-packages/releases](https://github.com/mochi-hpc/mochi-conda-packages/releases).
The env yml ([environment-polaris-stream.yml](environment-polaris-stream.yml))
does not pin `mofka`, `diaspora-stream-api`, or `diaspora-stream-octopus`, so
whatever the staged channel contains is what you get. The snippet in §1 pins
the channel to **`TAG=2026-03-30`** — the last release whose yokan and
diaspora-stream-octopus agree on a libuuid pin (see the comment beside `TAG=`
in §1 for the conflict in ≥ 2026-04-27).

---

## 0. Login-node prerequisites

Each user is in a cgroup with `pids.max = 128`. Anything that spins up a
thread pool (mamba's solver, OpenBLAS, MKL, rdkafka) eventually fails with
`RuntimeError: can't start new thread` or segfaults. Two consequences:

- **Use plain `conda`, not `mamba`** (mamba's solver uses a thread pool).
- **Cap thread pools** in every command from this guide:

    ```bash
    export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 NUMEXPR_NUM_THREADS=1
    export CONDA_FETCH_THREADS=1 CONDA_EXTRACT_THREADS=1
    ```

Load conda:

```bash
module use /soft/modulefiles/ && module load conda
```

---

## 1. Stage the mochi-hpc conda channel

Conda does not expand `$HOME` or env vars in channel URLs, so the channel
must live at the absolute path hard-coded in
[environment-polaris-stream.yml:12](environment-polaris-stream.yml#L12)
(`/home/haochenpan/mochi-conda-packages`). If your username isn't
`haochenpan`, either symlink that path or `sed`-replace the URL in the yml
before §2.

```bash
mkdir -p /home/$USER/mochi-conda-packages && cd /home/$USER/mochi-conda-packages

# Pinned: 2026-04-27+ releases break the env — upstream rebuilt yokan
# against libuuid >=2.42 but didn't rebuild diaspora-stream-octopus (still
# pins util-linux <2.42), so the two no longer co-install. Revisit when a
# release bumps util-linux in diaspora-stream-octopus.
TAG=2026-03-30
curl -L "https://github.com/mochi-hpc/mochi-conda-packages/releases/download/$TAG/mochi-conda-channel-$TAG-linux-64-py3.12.tar.gz" \
    | tar -xz --strip-components=1

ls   # expect: linux-64/  noarch/  channeldata.json
```

To re-test a newer tag, set `TAG=` to the candidate and re-run — it overwrites
the extracted channel in place. Wipe `~/conda-envs/mofa-stream` before
recreating with §2 so conda actually re-solves against the new channel.

---

## 2. Create the conda env

First-time create (~10 min, mostly chargemol/raspa2):

```bash
cd ~/mof-generation-at-scale
conda env create \
    --file envs/environment-polaris-stream.yml \
    --prefix ~/conda-envs/mofa-stream
conda activate ~/conda-envs/mofa-stream
pip install ConfigSpace   # only needed for `mofkactl config generate`
```

After a new mochi-conda-packages release, re-stage with §1 and pull just the
mochi packages forward:

```bash
conda update --override-channels \
    -c file:///home/$USER/mochi-conda-packages -c conda-forge \
    --prefix ~/conda-envs/mofa-stream --yes \
    mofka diaspora-stream-api diaspora-stream-octopus
```

---

## 3. Verify the env

```bash
~/conda-envs/mofa-stream/bin/python tests/smoke_stream_env.py
```

Checks every import the stream workflow needs —
`diaspora_stream.api.Driver`, `mochi.mofka`, `liboctopus.so` (dlopen),
`diaspora_event_sdk.Client`, `colmena.queue.base`, `torch`, `ase`,
`mofa.diaspora`. Expected: `8/8 checks passed`. Any failure makes the env
unusable for stream workflows.

---

## 4. Start a local Mofka bedrock daemon (mofka mode only)

All bedrock launches — manual smoke runs (§6), the local launcher (§8), and
the PBS launcher (§8) — go through one helper:
[`start-bedrock.sh`](../start-bedrock.sh). It runs `mofkactl config generate`,
applies [`_patch-bedrock-config.py`](../_patch-bedrock-config.py) (flock →
`self`, yokan → `map` — see §9 for why both swaps are mandatory), and
launches bedrock on `ofi+tcp` (the only transport that works with the
parsl-forked workflow; see §8 and `mofa/diaspora.py`'s module docstring).

```bash
cd ~/mof-generation-at-scale
./start-bedrock.sh /tmp/mofka-test
# bedrock pid=<PID> workdir=/tmp/mofka-test addr=ofi+tcp://<ip>
#   export MOFKA_GROUP_FILE=/tmp/mofka-test/mofka.flock.json
export MOFKA_GROUP_FILE=/tmp/mofka-test/mofka.flock.json
```

Outputs in `/tmp/mofka-test/`: `mofka.flock.json` (the group file mofka
clients consume), `bedrock.pid` (for teardown), `bedrock.log`.

The launcher scripts (§8) call this same `start-bedrock.sh` automatically
when `STREAM_ENGINE=mofka` and `MOFKA_GROUP_FILE` is unset. Export
`MOFKA_GROUP_FILE` first to reuse a daemon started here.

When done, tear bedrock down:

```bash
kill "$(cat /tmp/mofka-test/bedrock.pid)"
rm -rf /tmp/mofka-test
```

---

## 5. Octopus tokens (one-time setup)

Octopus authenticates via Globus + AWS MSK Kafka. Bootstrap your tokens by
running [tests/smoke_octopus.py](../tests/smoke_octopus.py) once:

```bash
~/conda-envs/mofa-stream/bin/python tests/smoke_octopus.py
```

The first invocation walks you through an interactive Globus login and
caches tokens in `~/.diaspora/storage.db`. The same script also rotates AWS
keys via `create_key` and deletes any topics in your namespace — on a fresh
account both are no-ops, so first-time setup is safe. Subsequent runs are
non-interactive (see §7 for the cleanup use case).

**Expected output** on first-time setup (Globus prompt elided):

```
delete_user: …
create_key: access=AKIA…
list_namespaces: {}
deleted=0 remaining=0
```

---

## 6. Run [mofa/diaspora.py](../mofa/diaspora.py) — 5-topic Colmena round-trip

Exercises `DiasporaQueues` end-to-end: `send_inputs → get_task →
send_result → get_result` on each of `generation`, `lammps`, `cp2k`,
`training`, `assembly`. The mofka mode talks to the bedrock daemon from §4
(re-use the same `MOFKA_GROUP_FILE`); octopus talks to AWS MSK via cached
Globus tokens.

Shared shell setup (re-export §0 caps, then):

```bash
P=~/conda-envs/mofa-stream/lib
PRELOAD="$P/liblmdb.so:$P/libleveldb.so"
PY=~/conda-envs/mofa-stream/bin/python
```

| Mode | Command | What it exercises |
|---|---|---|
| `mofka` | `LD_PRELOAD=$PRELOAD LD_LIBRARY_PATH=$P $PY -u mofa/diaspora.py mofka --group-file "$MOFKA_GROUP_FILE"` | Opens `Driver(backend="mofka")` against the §4 bedrock, creates topics, auto-adds a memory partition per topic, round-trips one task+result per topic over margo/mochi RPCs. |
| `octopus` | `$PY -u mofa/diaspora.py octopus` | Opens `Driver(backend="octopus")` against AWS MSK: pulls Globus tokens, signs IAM, creates Kafka topics, round-trips over librdkafka, then deletes its prefix-scoped topics on exit. |

**Expected output** (both modes), final two log lines:

```
… mofa.diaspora INFO assembly: <hash> -> {'input': <hash>, 'output': <2*hash>}
… mofa.diaspora INFO RESULT: PASS (5 round-trips on <mode>)
```

Process exits 0. `mofa/diaspora.py` uses `os._exit` because the diaspora
Driver's C++ destructors hang on regular interpreter shutdown. The first
octopus invocation against a fresh Kafka topic may take >60 s to propagate;
re-run if it times out.

---

## 7. Wipe lingering kafka topics — [tests/smoke_octopus.py](../tests/smoke_octopus.py)

`diaspora.py octopus` deletes its own topics on exit, but if a run dies
before its cleanup phase the prefix-scoped topics stay around and eat into
the per-user kafka topic budget (symptom: subsequent runs fail with `Unable
to create broker thread`). Re-run the same script from §5 to walk
`delete_user → create_key → list_namespaces → delete_topic` over every
topic in the caller's namespace. Destructive — it also rotates your AWS
access/secret keys.

```bash
OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 \
    $PY tests/smoke_octopus.py
```

**Expected output** (N = number of stale topics found):

```
delete_user: …
create_key: access=AKIA…
list_namespaces: {'<ns>': ['dq_xxxx_requests', 'dq_xxxx_generation_result', …]}
delete_topic ns=<ns> topic=…: …
delete_topic ns=<ns> topic=…: …
deleted=<N> remaining=0
```

Exits 0 if `remaining == 0`. A non-zero exit means the server reported
topics still present after the delete loop — re-run, or check for a leaked
producer/consumer still holding handles to the topic.

---

## 8. Run [run_parallel_workflow.py](../run_parallel_workflow.py) via the launcher scripts

Two launchers bundle the workflow's prerequisites (thread caps,
`LD_PRELOAD`, mongod-on-PATH, redis, optional bedrock via §4's
`start-bedrock.sh`, scratch cleanup):

- [run-mofa-stream-local.sh](../run-mofa-stream-local.sh) — login-node
  smoke. Pins `MONGO_CPU_SET=0` so mongod's internal thread pools stay
  small. Still likely to fail on the §0 256-PID cap if you have a
  VSCode-remote session running (it eats ~190 of the 256 by itself);
  use a bare SSH session if you need this to complete.
- [run-mofa-stream-pbs.sh](../run-mofa-stream-pbs.sh) — compute-node
  submission. Pins `MONGO_CPU_SET=0-3`. Edit `#PBS -A` for your
  allocation. **Validated end-to-end** on a compute node with the
  mofka backend (PBS job 7167971): six bedrock-mediated task
  round-trips, zero `Traceback` / `TimeoutException` /
  `ABT_ERR_INV_XSTREAM`, task server alive for the full 30 min cap.

### Launch matrix

| Backend | Login | Compute (PBS) |
|---|---|---|
| `files` (per-topic on-disk logs, no daemon) | `./run-mofa-stream-local.sh` | `qsub -A <project> run-mofa-stream-pbs.sh` |
| `mofka` (auto-runs §4's `start-bedrock.sh` if `MOFKA_GROUP_FILE` is unset) | `STREAM_ENGINE=mofka ./run-mofa-stream-local.sh` | `qsub -A <project> -v PBS_STREAM_ENGINE=mofka run-mofa-stream-pbs.sh` |
| `octopus` (AWS MSK via cached Globus tokens, see §5) | `STREAM_ENGINE=octopus ./run-mofa-stream-local.sh` | `qsub -A <project> -v PBS_STREAM_ENGINE=octopus run-mofa-stream-pbs.sh` |

The PBS launcher reads `PBS_STREAM_ENGINE` first, then `STREAM_ENGINE`.
Use the PBS-prefixed form when submitting because the launcher's
`#!/bin/bash -le` re-sources `.bash_profile` *after* PBS sets `-v`
vars, which otherwise clobbers any `STREAM_ENGINE` that users with
octopus-defaulted profiles pass through `qsub -v`.

Set `MOFKA_GROUP_FILE=/path/to/mofka.flock.json` to reuse a bedrock you
started by hand via §4. `octopus` requires `~/.diaspora/storage.db` to be
populated first via §5's `smoke_octopus.py`.

### How `mofka` mode is wired

The wiring story (Argobots/thallium ES affinity → dispatcher thread, fork
hook, `timeout=None` poll-forever semantics, skip-flush) lives in
[`mofa/diaspora.py`](../mofa/diaspora.py)'s module and `_MofkaDispatcher`
docstrings. The two launcher-side requirements (bedrock on `ofi+tcp://<ip>`
and yokan on `map`) are baked into `start-bedrock.sh` — see §4.

---

## 9. Known issues (runtime symptoms)

Env-build conflicts (libuuid, ConfigSpace) are covered in §1 and §2.

| Symptom | Cause | Fix |
|---|---|---|
| `RuntimeError: can't start new thread` during `conda env create` | 128-PID cgroup cap + mamba's solver | Use `conda`, set `CONDA_FETCH_THREADS=1 CONDA_EXTRACT_THREADS=1` |
| `OpenBLAS blas_thread_init: pthread_create failed` | numpy/scipy default to all cores | Export the four `*_NUM_THREADS=1` caps from §0 |
| `Unable to create broker thread` / segfault partway through `diaspora.py octopus` | librdkafka can't spawn enough broker threads — usually BLAS workers stole the per-user thread budget, or leftover python processes are still holding threads | Apply §0 caps; `pkill -f diaspora.py` to drop stale runs; run §7 to wipe lingering kafka topics |
| `bedrock` exits with `undefined symbol: mdb_env_create` or `leveldb::WriteBatch::~WriteBatch` | `libyokan-server.so` doesn't declare lmdb/leveldb in `DT_NEEDED` | `LD_PRELOAD="$P/liblmdb.so:$P/libleveldb.so"` |
| `bedrock` exits with `cannot use key() for non-object iterators` | `mofkactl config generate` emits a JSON array | Unwrap with the snippet in §4b |
| `No ABT-IO provider provided or found in server` from `add_default_partition` (mofka 0.9+) | `add_default_partition` now requires an abt-io provider and a `partition_config` path | `mofa.diaspora.DiasporaQueues` calls `add_memory_partition` instead — works against the minimal bedrock config and is appropriate for ephemeral test data |
| `Yokan error: Invalid mode` / bedrock logs `yk_put_direct_ult:132: mode not supported by database` on `create_topic` | mofkactl emits `leveldb` (master) and `unqlite` (metadata) yokan backends; both reject the `put_direct` mode mofka 0.8.2 uses. | Patch the yokan providers to `{"type": "map", "config": {}}` (or `rocksdb` for persistence). `_patch-bedrock-config.py` applies this; the launcher scripts call it automatically. |
| `RuntimeError: ABT_xstream_self(&es) returned ABT_ERR_INV_XSTREAM` from any Driver/topic/producer/consumer call, OR `mofka` mode hangs `run_parallel_workflow.py` mid-agent-startup with bedrock showing only the daemon-startup line | mochi-mofka uses Argobots/thallium; any such call from a pthread other than the one that constructed the `Driver` aborts or deadlocks. Surfaces synchronously *or* as a hang depending on which call ran first. | Funnel all such calls through `_MofkaDispatcher`. See [`mofa/diaspora.py`](../mofa/diaspora.py) module docstring. |
| `producer.flush().wait(timeout_ms=X)` always blocks the full X ms even on an empty queue | mofka 0.8.2 / diaspora-stream-api bug — flush futures don't resolve early | Skip the per-message flush; `push().wait()` already returned on broker ack. Flush once at shutdown if persistence is needed. |
| Parsl task server shuts down after exactly one task; the workflow then sits idle while parsl drains the in-flight task | Colmena's `BaseTaskServer.listen_and_launch` catches `TimeoutException` from `queues.get_task(timeout)` as a kill signal. A finite budget on `timeout=None` (colmena's "block forever") shuts the server down after one task. | `_get_message` treats `timeout=None` as poll-forever. See [`mofa/diaspora.py`](../mofa/diaspora.py) module docstring. |
| `qsub -v STREAM_ENGINE=mofka run-mofa-stream-pbs.sh` runs the workflow under the wrong backend | Launcher's `#!/bin/bash -le` re-sources `.bash_profile` *after* PBS sets `-v` vars; `.bash_profile` may re-export `STREAM_ENGINE`. | Use `qsub -v PBS_STREAM_ENGINE=mofka …`; the launcher reads `PBS_STREAM_ENGINE` first. |
