"""Verify two independent nodes reconnect after the configured TCP idle timeout."""
import argparse
import contextlib
import json
import os
from pathlib import Path
import socket
import subprocess
import time


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    out = args.directory.resolve()
    out.mkdir(parents=True, exist_ok=False)
    executable = out / ("node.exe" if os.name == "nt" else "node")
    subprocess.run(["go", "build", "-o", str(executable), "./cmd/node"], check=True)
    state = out / "state"
    ids = subprocess.check_output([executable, "gen-identities", "2", state], text=True).splitlines()
    with contextlib.ExitStack() as stack:
        sockets = [stack.enter_context(socket.socket()) for _ in ids]
        for sock in sockets:
            sock.bind(("127.0.0.1", 0))
        ports = [sock.getsockname()[1] for sock in sockets]
    peer = f"127.0.0.1:{ports[0]}"
    processes = []
    try:
        with contextlib.ExitStack() as stack:
            for i, port in enumerate(ports):
                configuration = {
                    "node": {"port": port, "state_dir": str(state / f"node-{i}"),
                             "read_timeout": "300ms", "write_timeout": "1s"},
                    "dht": {"k": 3, "refresh_interval": "30s"},
                    "protocol": {"version": 1, "codec": "msgpack"},
                    "admission": {"mode": "allowlist", "node_ids": ids},
                    "bootstrap": {"peers": [peer] if i else [], "pins": {peer: ids[0]} if i else {}},
                }
                path = out / f"node-{i}.json"
                path.write_text(json.dumps(configuration, indent=2), encoding="utf-8")
                logfile = stack.enter_context((out / f"node-{i}.log").open("w", encoding="utf-8"))
                process = subprocess.Popen([executable, "console", path], stdin=subprocess.PIPE,
                                           stdout=subprocess.PIPE, stderr=logfile, text=True)
                processes.append(process)
                process.stdout.readline()
                for _ in range(50):
                    try:
                        with socket.create_connection(("127.0.0.1", port), timeout=.1):
                            break
                    except OSError:
                        time.sleep(.1)
                else:
                    raise RuntimeError(f"node {i} did not start")
            client = processes[1]
            time.sleep(.2)
            lookups = []
            for _ in range(2):
                client.stdin.write(f"lookup {ids[0]}\n")
                client.stdin.flush()
                lookup = json.loads(client.stdout.readline())
                if ids[0] not in lookup["closest"] or lookup["rpcs"] != 1:
                    raise RuntimeError("lookup failed")
                lookups.append(lookup)
                time.sleep(1.3)
            (out / "lookups.json").write_text(json.dumps(lookups, indent=2), encoding="utf-8")
            for process in reversed(processes):
                process.stdin.write("quit\n")
                process.stdin.flush()
                if process.wait(timeout=10) != 0:
                    raise RuntimeError("node exited with an error")
    finally:
        for process in processes:
            if process.poll() is None:
                process.terminate()
                process.wait(timeout=10)
    logs = [(out / f"node-{i}.log").read_text(encoding="utf-8") for i in range(2)]
    if not any("rpc: connection closed" in log and "i/o timeout" in log for log in logs):
        raise RuntimeError("idle timeout was not recorded")
    print(f"PASS: independent processes, idle timeout, and reconnection. Logs: {out}")


if __name__ == "__main__":
    main()
