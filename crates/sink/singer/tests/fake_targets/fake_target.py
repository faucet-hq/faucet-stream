#!/usr/bin/env python3
"""Dependency-free fake Singer target for faucet-sink-singer tests.

Reads Singer messages from stdin. Config (`--config FILE`) keys:
  path       JSON Lines file every RECORD is appended to (with `_version`)
  log        file each event is appended to: spawn / schema / state / activate / exit
  mode       echo (default) | silent | echo_at_exit | crash | exit_early | hang | stale_state
             (stale_state: echoes a STATE that is not the flush marker and exits 0 unread)
             (hang: ignores SIGTERM and never exits after end of input)
             (spoof: echoes markers of another stream / a never-sent sequence / a wrong
              nonce, never the real one)
             (buffer: holds every RECORD and writes them only at end of input)
  stderr_lines  extra stderr lines written before a crash
  crash_after  records to accept before crashing (mode crash)
  secret     echoed to stderr by mode crash (the sink must redact it)
  delay_start  seconds to sleep before reading stdin (back-pressure tests)
Environment: FAKE_TARGET_TAG, when set, is logged on spawn; FAKE_TARGET_SECRET,
when set, is echoed to stderr by mode crash too.
"""
import json
import os
import signal
import sys
import time


def main():
    args = sys.argv[1:]
    cfg = json.load(open(args[args.index("--config") + 1]))
    mode = cfg.get("mode", "echo")
    path = cfg["path"]
    log_path = cfg.get("log")

    def log(event):
        if log_path:
            with open(log_path, "a") as f:
                f.write(json.dumps(event) + "\n")

    log({"event": "spawn", "tag": os.environ.get("FAKE_TARGET_TAG"), "args": args[2:]})
    if mode == "exit_early":
        sys.stderr.write("refusing input\n")
        sys.exit(0)
    if mode == "stale_state":
        print(json.dumps({"type": "STATE", "value": {"not": "yours"}}), flush=True)
        sys.exit(0)
    print("fake target ready (not a Singer message)", flush=True)
    if mode == "hang":
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
    if cfg.get("delay_start"):
        time.sleep(float(cfg["delay_start"]))

    out = open(path, "a")
    records = 0
    last_state = None
    held = []
    for line in sys.stdin:
        msg = json.loads(line)
        kind = msg["type"]
        if kind == "SCHEMA":
            log({"event": "schema", "stream": msg["stream"], "schema": msg["schema"],
                 "key_properties": msg.get("key_properties")})
        elif kind == "RECORD":
            rec = dict(msg["record"])
            if "version" in msg:
                rec["_version"] = msg["version"]
            rec["_stream"] = msg["stream"]
            if mode == "buffer":
                held.append(json.dumps(rec) + "\n")
            else:
                out.write(json.dumps(rec) + "\n")
            records += 1
            if mode == "crash" and records >= int(cfg.get("crash_after", 1)):
                out.flush()
                for i in range(int(cfg.get("stderr_lines", 0))):
                    sys.stderr.write("noise line %d\n" % i)
                sys.stderr.write("fatal: cannot load record with key %s\n" % cfg.get("secret"))
                if os.environ.get("FAKE_TARGET_SECRET"):
                    sys.stderr.write("env %s\n" % os.environ["FAKE_TARGET_SECRET"])
                sys.stderr.flush()
                sys.exit(3)
        elif kind == "STATE":
            out.flush()
            os.fsync(out.fileno())
            last_state = msg["value"]
            log({"event": "state", "value": last_state, "records": records})
            if mode == "echo":
                print(json.dumps({"type": "STATE", "value": last_state}), flush=True)
            if mode == "spoof":
                fl = (last_state or {}).get("faucet_flush", {})
                for fake in (
                    {"stream": "other", "seq": fl.get("seq", 1), "nonce": fl.get("nonce")},
                    {"stream": fl.get("stream"), "seq": 999, "nonce": fl.get("nonce")},
                    {"stream": fl.get("stream"), "seq": fl.get("seq", 1), "nonce": "stale"},
                    {"stream": fl.get("stream"), "seq": fl.get("seq", 1)},
                ):
                    print(json.dumps({"type": "STATE", "value": {"faucet_flush": fake}}), flush=True)
        elif kind == "ACTIVATE_VERSION":
            out.flush()
            out.close()
            version = msg["version"]
            kept = [l for l in open(path) if json.loads(l).get("_version", version) >= version]
            with open(path, "w") as f:
                f.writelines(kept)
            out = open(path, "a")
            log({"event": "activate", "version": version})
    for held_line in held:
        out.write(held_line)
    out.close()
    if mode == "echo_at_exit" and last_state is not None:
        print(json.dumps({"type": "STATE", "value": last_state}), flush=True)
    log({"event": "exit", "records": records})
    if mode == "hang":
        while True:
            time.sleep(60)


if __name__ == "__main__":
    main()
