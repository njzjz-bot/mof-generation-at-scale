"""Diaspora Stream implementation of ColmenaQueues.

Run as an end-to-end Colmena round-trip (send_inputs / get_task / send_result
/ get_result on each of generation, lammps, cp2k, training, assembly). Mofka
needs a local bedrock daemon (see envs/polaris-stream.md section 4); octopus
uses cached Globus tokens at ~/.diaspora/storage.db (GlobusClient().create_key()
mints fresh AWS creds and bootstrap servers at runtime — no AWS_* or bootstrap
env vars need to be pre-set).

    # mofka — LD_PRELOAD pulls in lmdb/leveldb that libyokan-server.so dlopens.
    P=~/conda-envs/mofa-stream/lib
    LD_PRELOAD="$P/liblmdb.so:$P/libleveldb.so" LD_LIBRARY_PATH=$P \
        ~/conda-envs/mofa-stream/bin/python -u mofa/diaspora.py mofka \
            --group-file /tmp/mofka-test/mofka.flock.json

    # octopus — no LD_PRELOAD needed.
    ~/conda-envs/mofa-stream/bin/python -u mofa/diaspora.py octopus

On many-core shared hosts (e.g. a 256-core node), cap BLAS workers before
running — otherwise numpy auto-spawns one thread per core on import and
starves librdkafka's broker threads ("Unable to create broker thread"):

    OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 <command above>
"""

import json
import logging
import os
import queue as _queue
import threading
import time
from typing import Collection, Dict, Optional, Tuple, Union, Literal, Any

from colmena.exceptions import TimeoutException
from colmena.models import SerializationMethod
from colmena.queue.base import ColmenaQueues
from diaspora_stream.api import Driver

logger = logging.getLogger(__name__)


def value_serializer(v):
    return json.dumps(v).encode("utf-8")


def value_deserializer(x):
    return json.loads(x.decode("utf-8"))


def _error_if_unconnected(f):
    def wrapper(queue: 'DiasporaQueues', *args, **kwargs) -> Any:
        # Lazy reconnect: the queues object loses its driver after a fork
        # (see _on_fork) so the first call in a child has to re-establish
        # the connection. Failing here just means connect() was skipped,
        # which is fine — the child reopens its own Driver on demand.
        if not queue.is_connected:
            queue.connect()
        return f(queue, *args, **kwargs)

    return wrapper


# Sentinel for graceful dispatcher shutdown.
_DISPATCHER_STOP = object()


class _MofkaDispatcher:
    """A thread that owns the mofka Driver, its topics, producers and
    consumers, and serves push/pull requests from any caller thread.

    Mochi-mofka uses Argobots underneath; calling into thallium/margo from a
    pthread that was not the one which initialised Argobots fails with
    ``ABT_ERR_INV_XSTREAM`` (the thread is not a registered execution
    stream). Whichever Python thread constructs ``Driver(backend="mofka")``
    becomes the registered ES, so all subsequent Driver/topic/producer/
    consumer calls have to happen on that same thread. Colmena's
    MOFAThinker spawns ~11 agent threads that all need to talk to the
    queues, so we run the Driver on a dedicated dispatcher thread and
    funnel every operation through ``_req_queue``.

    Each "recv" call reuses a per-consumer pending FutureEvent across
    short-timeout waits so we get the same poll semantics as the original
    single-process loop in `_get_message` — pull() once, wait() many.
    """

    def __init__(self, queue_names, group_file, partition_rank):
        self._queue_names = list(queue_names)
        self._group_file = group_file
        self._partition_rank = partition_rank
        self._req_queue: _queue.Queue = _queue.Queue()
        self._ready = threading.Event()
        self._init_error: Optional[BaseException] = None
        self._thread = threading.Thread(
            target=self._loop, name="MofkaDispatcher", daemon=True
        )
        self._thread.start()
        self._ready.wait()
        if self._init_error is not None:
            raise self._init_error

    def _loop(self):
        topics: Dict[str, Dict[str, Any]] = {}
        try:
            from mochi.mofka.client import MofkaDriver  # noqa: F401 lazy

            driver = Driver(
                backend="mofka", options={"group_file": self._group_file}
            )
            for qn in self._queue_names:
                if not driver.topic_exists(qn):
                    try:
                        logger.info("dispatcher: create_topic %s", qn)
                        driver.create_topic(name=qn)
                        admin = MofkaDriver(group_file=self._group_file)
                        admin.add_memory_partition(
                            topic_name=qn, server_rank=self._partition_rank
                        )
                    except Exception as e:
                        # Lost a race with a sibling dispatcher (e.g. the
                        # parsl-forked task-server process) that already
                        # ran create_topic. Re-check; raise only if the
                        # topic truly isn't there.
                        if "already exists" not in str(e).lower():
                            raise
                        if not driver.topic_exists(qn):
                            raise
                topics[qn] = {
                    "topic": driver.open_topic(qn),
                    "producer": None,
                    "consumer": None,
                    "pending_pull": None,
                }
            logger.info("dispatcher: %d topic(s) pre-wired", len(topics))
        except BaseException as e:  # noqa: BLE001 — caller re-raises
            self._init_error = e
            self._ready.set()
            return

        self._ready.set()

        while True:
            req = self._req_queue.get()
            if req is _DISPATCHER_STOP:
                return
            op, qname, payload, fut = req
            try:
                t = topics[qname]

                if op == "send":
                    if t["producer"] is None:
                        t["producer"] = t["topic"].producer(
                            f"producer-{qname}"
                        )
                    # push().wait() returns as soon as the event is
                    # accepted by the broker. mofka's flush().wait()
                    # ALWAYS blocks the full timeout even with nothing
                    # batched, so skip it — the upstream
                    # test_concurrent_producer_consumer.py also pushes
                    # without a per-message flush.
                    t["producer"].push(payload).wait(timeout_ms=10000)
                    fut.put((True, None))
                elif op == "recv":
                    timeout_ms = payload
                    if t["consumer"] is None:
                        t["consumer"] = t["topic"].consumer(
                            f"consumer-{qname}"
                        )
                    if t["pending_pull"] is None:
                        t["pending_pull"] = t["consumer"].pull()
                    ev = t["pending_pull"].wait(timeout_ms=timeout_ms)
                    md = None
                    if ev is not None and ev.event_id is not None:
                        md = ev.metadata
                        ev.acknowledge()
                        t["pending_pull"] = None
                    fut.put((True, md))
                else:
                    fut.put((False, ValueError(f"unknown op {op!r}")))
            except BaseException as e:  # noqa: BLE001
                fut.put((False, e))

    def submit(self, op: str, qname: str, payload: Any) -> Any:
        if not self._thread.is_alive():
            raise RuntimeError("Mofka dispatcher thread is not running")
        fut: _queue.Queue = _queue.Queue()
        self._req_queue.put((op, qname, payload, fut))
        ok, result = fut.get()
        if not ok:
            raise result
        return result

    def stop(self):
        if self._thread.is_alive():
            self._req_queue.put(_DISPATCHER_STOP)

    @property
    def alive(self) -> bool:
        return self._thread.is_alive()


class DiasporaQueues(ColmenaQueues):
    def __init__(
        self,
        topics: Collection[str],
        prefix: str = "mofa_test2",
        serialization_method: Union[
            str, SerializationMethod
        ] = SerializationMethod.PICKLE,
        keep_inputs: bool = True,
        proxystore_name: Optional[Union[str, Dict[str, str]]] = None,
        proxystore_threshold: Optional[Union[int, Dict[str, int]]] = None,
        stream_engine: Literal["file", "mofka", "kafka", "octopus"] = "file",
        stream_conf: Dict[str, str] = { "region": "us-east-1", "auto_offset_reset": "earliest", "root_path": "stream"}
    ):
        self.stream_engine = stream_engine

        if self.stream_engine == "octopus":
            from diaspora_event_sdk import Client as GlobusClient

            c = GlobusClient()
            key_result = c.create_key()
            region = stream_conf["region"]
            authorization = c.app.get_authorizer(c.DIASPORA_RESOURCE_SERVER).get_authorization_header()

            # AWS_* are read by librdkafka's aws_msk_iam SASL plugin via boto3's
            # default credential chain — they're not referenced by name in this file.
            os.environ["AWS_SECRET_ACCESS_KEY"] = key_result["secret_key"]
            os.environ["AWS_ACCESS_KEY_ID"] = key_result["access_key"]
            os.environ["AWS_REGION"] = region
            os.environ["OCTOPUS_SUBJECT"] = c.subject_openid
            os.environ["OCTOPUS_AUTHORIZATION"] = authorization

            self.driver_config = {
                "kafka": {"bootstrap.servers": key_result["endpoint"].split(",")},
                "aws_msk_iam": {"region": region},
                "octopus": {
                    "subject_env": "OCTOPUS_SUBJECT",
                    "authorization_env": "OCTOPUS_AUTHORIZATION",
                },
                "namespace": c.namespace,
            }
        elif self.stream_engine == "mofka":
            if "group_file" not in stream_conf:
                raise ValueError("mofka backend requires 'group_file' in stream_conf")
            self.driver_config = {"group_file": stream_conf["group_file"]}
            self._mofka_group_file = stream_conf["group_file"]
            self._mofka_partition_rank = int(stream_conf.get("partition_rank", 0))
        else:
            self.driver_config = {
                "root_path": stream_conf["root_path"]
            }


        super().__init__(
            topics,
            serialization_method,
            keep_inputs,
            proxystore_name,
            proxystore_threshold,
        )
        # self.topics is handled in super
        self.prefix = prefix

        # State for the mofka dispatcher path.
        self._dispatcher: Optional[_MofkaDispatcher] = None

        # State for the non-mofka path: a single driver + per-queue producer
        # /consumer cache (no concurrency hazards because diaspora-stream's
        # file backend and librdkafka are both pthread-safe).
        self.driver = None
        self.opened_topics: Dict[str, Dict[str, Any]] = {}
        self._driver_lock = threading.RLock()
        # Guards lazy dispatcher startup so two worker threads can race
        # into the first queue op without spawning duplicate dispatchers.
        self._connect_lock = threading.Lock()

        # For mofka we defer connect() to the first queue operation. The
        # dispatcher thread that owns the Driver initialises Argobots /
        # margo state on the thread that constructed the Driver; if that
        # happens in the parent before colmena's ParslTaskServer fork()s,
        # the child inherits a half-finalised Argobots context (the
        # dispatcher pthread is gone but its C state lingers) and a
        # fresh Driver in the child hangs. Building the dispatcher on
        # demand AFTER the fork keeps each process's Argobots state
        # entirely its own. The non-mofka backends are pthread-safe so
        # eager connect is fine.
        if self.stream_engine != "mofka":
            self.connect()

        # Fork safety. Colmena's ParslTaskServer runs as a
        # multiprocessing.Process which fork()s the parent — the child
        # inherits a mochi Driver carrying margo threads + per-process
        # state that's only valid in the parent. Reads in the child
        # surface as "Could not parse JSON: empty input". We drop the
        # inherited Driver (and dispatcher thread) in the child and let
        # _error_if_unconnected rebuild it on first use. With na+sm
        # transport, the rebuilt Driver still deadlocks because parent +
        # child contend on a /dev/shm region keyed by margo address — so
        # mofka deployments using na+sm are still single-process-only.
        # For multi-process use (this workflow), bedrock must use a
        # TCP-class transport like ofi+tcp://<ip> so parent and child get
        # distinct sockets; the launcher scripts pick that automatically.
        # See envs/polaris-stream.md §4 and §8.
        os.register_at_fork(after_in_child=self._on_fork)

    # ------------------------------------------------------------------ helpers

    def _expected_queue_names(self):
        """The full set of {prefix}_… queue names ColmenaQueues will route
        through this object. Pre-creating them up front lets the mofka
        dispatcher build every topic/producer/consumer before the colmena
        agent threads start poking at us."""
        return [f"{self.prefix}_requests"] + [
            f"{self.prefix}_{t}_result" for t in self.topics
        ]

    # ------------------------------------------------------------------ fork

    def _on_fork(self):
        # The dispatcher thread does not survive fork (fork copies only the
        # calling thread). Drop it and let lazy connect() respawn one in the
        # child the first time someone calls into the queue.
        self._dispatcher = None
        self.driver = None
        self.opened_topics = {}
        self._driver_lock = threading.RLock()
        self._connect_lock = threading.Lock()

    # ------------------------------------------------------------------ pickle

    def __setstate__(self, state):
        super().__setstate__(state)

        if self.driver == 'connected' or state.get('_dispatcher') == 'connected':
            self.driver = None
            self._dispatcher = None
            self.opened_topics = {}
            self.connect()

    def __getstate__(self):
        state = super().__getstate__()
        if self.is_connected:
            if self.stream_engine == "mofka":
                state['_dispatcher'] = 'connected'
                state['driver'] = None
                state['opened_topics'] = {}
            else:
                state['driver'] = 'connected'
                state['opened_topics'] = {
                    queue: {k: 'connected' for k in entry}
                    for queue, entry in self.opened_topics.items()
                }
        return state

    # ------------------------------------------------------------------ connect

    def connect(self):
        """Connect to the Diaspora Stream driver.

        For mofka, starts the dedicated dispatcher thread which owns the
        Driver and pre-creates every expected topic. For files/octopus,
        opens a Driver on the calling thread and leaves topic creation
        lazy (the existing code path)."""
        if self.stream_engine == "mofka":
            with self._connect_lock:
                if self._dispatcher is not None and self._dispatcher.alive:
                    return
                self._dispatcher = _MofkaDispatcher(
                    queue_names=self._expected_queue_names(),
                    group_file=self._mofka_group_file,
                    partition_rank=self._mofka_partition_rank,
                )
            return

        if not self.driver:
            self.driver = Driver(backend=self.stream_engine, options=self.driver_config)

            for queue in self.opened_topics.keys():
                if 'topic' in self.opened_topics[queue]:
                    if self.opened_topics[queue]['topic'] == "connected":
                        self.opened_topics[queue]['topic'] = self.driver.open_topic(queue)

                    if 'producer' in self.opened_topics[queue] and self.opened_topics[queue]['producer'] == "connected":
                        self.opened_topics[queue]['producer'] = self.opened_topics[queue]['topic'].producer(f'producer-{queue}')
                    if 'consumer' in self.opened_topics[queue] and self.opened_topics[queue]['consumer'] == "connected":
                        self.opened_topics[queue]['consumer'] = self.opened_topics[queue]['topic'].consumer(f'consumer-{queue}')

    def disconnect(self):
        """Disconnect from the server.

        Useful if sending the connection object to another process.
        """
        if self._dispatcher is not None:
            self._dispatcher.stop()
            self._dispatcher = None
        self.driver = None
        self.opened_topics = {}

    # ------------------------------------------------------------------ non-mofka topic helpers

    def get_or_create_queue(self, queue, requester: Literal["producer", "consumer"]):
        """Used by the file/octopus paths. Mofka does not call this — its
        producers/consumers are owned by the dispatcher thread."""
        with self._driver_lock:
            if queue in self.opened_topics:
                if requester in self.opened_topics[queue]:
                    return self.opened_topics[queue][requester]

                if requester == "producer":
                    self.opened_topics[queue][requester] = self.opened_topics[queue]["topic"].producer(f"producer-{queue}")
                else:
                    self.opened_topics[queue][requester] = self.opened_topics[queue]["topic"].consumer(f"consumer-{queue}")
                return self.opened_topics[queue][requester]

            if not self.driver.topic_exists(queue):
                self.driver.create_topic(name=queue)
                if self.stream_engine == "octopus":
                    # octopus' create_topic is eventually consistent: open_topic
                    # called immediately after create returns "Topic not found".
                    deadline = time.time() + 30
                    while not self.driver.topic_exists(queue):
                        if time.time() > deadline:
                            raise TimeoutError(f"octopus topic {queue!r} did not propagate in 30s")
                        time.sleep(0.5)

            topic = self.driver.open_topic(queue)
            self.opened_topics[queue] = {"topic": topic}
            if requester == "producer":
                rq = topic.producer(f"producer-{queue}")
            else:
                rq = topic.consumer(f"consumer-{queue}")
            self.opened_topics[queue][requester] = rq
            return rq

    # ------------------------------------------------------------------ send/recv

    def _send_message(self, message, queue):
        if not self.is_connected:
            self.connect()

        if self.stream_engine == "mofka":
            self._dispatcher.submit("send", queue, message)
            return

        producer = self.get_or_create_queue(queue, "producer")
        producer.push(message).wait(timeout_ms=10000)
        # The mofka path skips flush() because mofka 0.8.2's
        # flush().wait() always blocks the full timeout. The files /
        # octopus backends need flush() to persist the message.
        producer.flush().wait(timeout_ms=10000)

    def _get_message(self, queue, timeout: float = None):
        if not self.is_connected:
            self.connect()
        # timeout=None means "block until a message arrives" (colmena
        # BaseTaskServer constructs without a timeout arg → listen_and_launch
        # calls get_task(None) and expects to block forever; raising
        # TimeoutException there is interpreted as a kill signal and shuts
        # the server down). Finite timeout is treated as a hard deadline.
        budget = None if timeout is None else max(1.0, float(timeout))

        if self.stream_engine == "mofka":
            # Per-poll dispatcher round-trip kept small so concurrent
            # consumers do not head-of-line-block one another. 1s is enough
            # granularity for both infinite-wait and finite-deadline callers.
            per_poll_ms = 1000
            start = time.time()
            while True:
                md = self._dispatcher.submit("recv", queue, per_poll_ms)
                if md is not None:
                    return md
                if budget is not None and time.time() - start > budget:
                    raise TimeoutException(
                        f'Consumer {queue} timed out waiting for message.'
                    )

        consumer = self.get_or_create_queue(queue, "consumer")
        future = consumer.pull()
        start = time.time()
        per_poll_ms = 1000
        while True:
            event = future.wait(timeout_ms=per_poll_ms)
            if event is not None:
                event.acknowledge()
                return event.metadata
            if budget is not None and time.time() - start > budget:
                raise TimeoutException(
                    f'Consumer {queue} timed out waiting for message.'
                )

    @_error_if_unconnected
    def _send_request(self, message: str, topic: str):
        queue = f"{self.prefix}_requests"
        event = {"message": message, "topic": topic}
        self._send_message(event, queue)

    @_error_if_unconnected
    def _get_request(self, timeout: float = None) -> Tuple[str, str]:
        queue = f'{self.prefix}_requests'
        md = self._get_message(queue, timeout)
        topic = md["topic"]
        request = md["message"]
        return topic, request


    @_error_if_unconnected
    def _send_result(self, message: str, topic: str):
        queue = f'{self.prefix}_{topic}_result'
        event = { "message": message }
        self._send_message(event, queue)

    @_error_if_unconnected
    def _get_result(self, topic: str, timeout: int = None) -> str:
        queue = f'{self.prefix}_{topic}_result'
        md = self._get_message(queue, timeout)
        return md["message"]

    @property
    def is_connected(self):
        if self.stream_engine == "mofka":
            return self._dispatcher is not None and self._dispatcher.alive
        return self.driver is not None


if __name__ == "__main__":
    import argparse
    import os
    import random
    import string

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        datefmt="%H:%M:%S",
    )
    logging.getLogger("kafka").setLevel(logging.ERROR)

    parser = argparse.ArgumentParser(description="DiasporaQueues end-to-end test for mofka and octopus.")
    parser.add_argument("mode", choices=["mofka", "octopus"])
    parser.add_argument("--group-file", help="path to mofka.flock.json (mofka only)")
    args = parser.parse_args()
    if args.mode == "mofka" and not args.group_file:
        parser.error("--group-file is required for mofka mode")

    TOPICS = ["generation", "lammps", "cp2k", "training", "assembly"]
    # Prefix kept <=14 chars so {prefix}_generation_result fits the web
    # service's 32-char validate_name cap.
    prefix = "dq_" + "".join(random.choices(string.ascii_lowercase + string.digits, k=7))
    conf = ({"group_file": args.group_file} if args.mode == "mofka"
            else {"region": "us-east-1", "auto_offset_reset": "earliest"})
    q = DiasporaQueues(topics=TOPICS, prefix=prefix, stream_engine=args.mode, stream_conf=conf)
    logger.info("queues ready: engine=%s prefix=%s", args.mode, prefix)

    rc = 0
    try:
        for topic in TOPICS:
            x = hash(topic) & 0xFF
            task_id = q.send_inputs(x, method=f"run_{topic}", topic=topic)
            got_topic, task = q.get_task(timeout=10)
            assert (got_topic, task.method) == (topic, f"run_{topic}"), (got_topic, task.method)
            task.deserialize()
            task.set_result({"input": x, "output": x * 2})
            task.serialize()
            q.send_result(task)
            res = q.get_result(topic=topic, timeout=10)
            assert res is not None and res.task_id == task_id, (res, task_id)
            logger.info("%s: %s -> %s", topic, x, res.value)
        logger.info("RESULT: PASS (%d round-trips on %s)", len(TOPICS), args.mode)
    except Exception:
        logger.exception("FAIL")
        rc = 1

    # Delete the prefix-scoped topics so they don't accumulate against the per-user
    # topic budget — octopus' kafka client starts failing with "Unable to create
    # broker thread" once too many topics exist. Mofka topics are scoped to the
    # local bedrock daemon and vanish on restart, so no cleanup is needed there.
    if args.mode == "octopus":
        from diaspora_event_sdk import Client
        admin = Client()
        created = [f"{prefix}_requests"] + [f"{prefix}_{t}_result" for t in TOPICS]
        for name in created:
            try:
                admin.delete_topic(name)
                logger.info("cleanup: deleted %s", name)
            except Exception as e:
                logger.warning("cleanup: delete_topic(%s) failed: %s", name, e)

    # os._exit skips Python finalizers; the Driver's C++ destructors hang on
    # regular interpreter exit.
    os._exit(rc)
