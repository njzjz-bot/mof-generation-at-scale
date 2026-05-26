"""HPC config for the diaspora-stream workflow on Polaris.

Loaded by run_parallel_workflow.py via ``--compute-config polaris-stream-config.py``
(see mofa.utils.config.load_variable). run_parallel_workflow.py runs on the LOGIN
node; PolarisStreamConfig keeps the streaming generator on the login node and
provisions the GPU compute block with Parsl's PBSProProvider. PBS knobs, the
worker conda env and the interchange address are read from the environment
(exported by run-mofa-stream-pbs.sh).
"""
from mofa.hpc.config import PolarisStreamConfig

hpc_config = PolarisStreamConfig()
