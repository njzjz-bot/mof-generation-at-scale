"""Patch a mofkactl-emitted bedrock config for single-process use.

mofkactl emits a JSON array of per-server configs and defaults to
flock=mpi + yokan={leveldb, unqlite}. The launcher needs:
- a single-object config (bedrock CLI rejects arrays)
- flock provider switched to 'self' with an absolute file path
- yokan backends switched to 'map' (leveldb/unqlite reject the put_direct
  mode mofka 0.8.2 uses for create_topic)

Usage: python _patch-bedrock-config.py <in.json> <out.json> <flock_file>
"""
import json
import sys


def main(in_path: str, out_path: str, flock_file: str) -> None:
    cfgs = json.load(open(in_path))
    cfg = cfgs[0]
    for p in cfg["providers"]:
        if p["type"] == "flock":
            p["config"]["bootstrap"] = "self"
            p["config"]["file"] = flock_file
        elif p["type"] == "yokan":
            p["config"]["database"] = {"type": "map", "config": {}}
    json.dump(cfg, open(out_path, "w"), indent=2)


if __name__ == "__main__":
    main(*sys.argv[1:4])
