#!/usr/bin/env python3
"""Build Ezenki peers and exercise the cross-language stream matrix."""
import argparse
import json
import os
import queue
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCENARIOS = ("operations", "session-cancel", "concurrent-cancel", "oversize", "close", "disconnect")


def check_fixtures():
    for name in ("wire.tsv", "ordering.tsv"):
        canonical = (ROOT / "tests" / "interop" / name).read_bytes()
        mirror = ROOT / "rust" / "tests" / "fixtures" / name
        if not mirror.exists() or mirror.read_bytes() != canonical:
            raise RuntimeError(f"Rust packaged test fixture drift: {mirror} differs from tests/interop/{name}")


def build(go, cargo, temp):
    go_bin = Path(temp) / ("interop-go.exe" if os.name == "nt" else "interop-go")
    result = subprocess.run([go, "build", "-o", str(go_bin), "./cmd/interop-peer"], cwd=ROOT / "go", text=True, capture_output=True)
    if result.returncode:
        raise RuntimeError("Go peer build failed:\n" + result.stdout + result.stderr)
    result = subprocess.run([cargo, "build", "--locked", "--features", "tcp", "--example", "interop_peer", "--message-format=json-render-diagnostics"], cwd=ROOT / "rust", text=True, capture_output=True)
    if result.returncode:
        raise RuntimeError("Rust peer build failed:\n" + result.stdout + result.stderr)
    artifact = None
    for line in result.stdout.splitlines():
        try:
            item = json.loads(line)
        except json.JSONDecodeError:
            continue
        if item.get("reason") == "compiler-artifact" and item.get("target", {}).get("name") == "interop_peer":
            artifact = item.get("executable")
    if not artifact:
        raise RuntimeError("cargo JSON output did not identify interop_peer executable:\n" + result.stdout + result.stderr)
    return {"go": str(go_bin), "rust": artifact}


class Peer:
    def __init__(self, command, name):
        self.name = name
        self.proc = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, bufsize=1)
        self.lines = queue.Queue()
        self.captured = []
        threading.Thread(target=self._read, daemon=True).start()

    def _read(self):
        for line in self.proc.stdout:
            self.captured.append(line.rstrip())
            self.lines.put(line.rstrip())

    def line(self, deadline, expected=None):
        while time.monotonic() < deadline:
            if self.proc.poll() is not None and self.lines.empty():
                raise RuntimeError(f"{self.name} exited {self.proc.returncode}; stdout={self.captured}; stderr={self.proc.stderr.read()}")
            try:
                line = self.lines.get(timeout=max(0.01, min(0.1, deadline - time.monotonic())))
            except queue.Empty:
                continue
            if expected is None or line.startswith(expected):
                return line
            raise RuntimeError(f"{self.name}: expected {expected!r}, got {line!r}")
        raise RuntimeError(f"{self.name}: timed out waiting for {expected}; stdout={self.captured}")

    def go(self, label):
        self.proc.stdin.write("GO " + label + "\n")
        self.proc.stdin.flush()

    def finish(self, scenario, deadline):
        self.line(deadline, "PASS " + scenario)
        code = self.proc.wait(timeout=max(0.1, deadline-time.monotonic()))
        if code:
            raise RuntimeError(f"{self.name} exited {code}; stdout={self.captured}; stderr={self.proc.stderr.read()}")

    def stop(self):
        if self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait()
        for stream in (self.proc.stdin, self.proc.stdout, self.proc.stderr):
            if stream:
                stream.close()


def case(bins, left_name, right_name, network, scenario, timeout_s, terminator, inject_mismatch=False):
    pair = f"{left_name}->{right_name}/{network}/{scenario}/{terminator}"
    deadline = time.monotonic() + timeout_s
    with tempfile.TemporaryDirectory(prefix="ezenki-interop-") as td:
        if network == "tcp":
            address = "127.0.0.1:0"
        else:
            if not hasattr(socket, "AF_UNIX"):
                print(f"SKIP {pair}: Unix sockets unavailable")
                return False
            address = str(Path(td) / "s.sock")
        peers = []
        try:
            def command(name, role, addr):
                args = [bins[name], "--role", role, "--network", network, "--address", addr, "--scenario", scenario, "--terminator", terminator]
                if inject_mismatch and role == "connect": args.extend(["--inject-mismatch", "true"])
                return args
            listener = Peer(command(left_name, "listen", address), "listener")
            peers.append(listener)
            ready = listener.line(deadline, "READY ")
            address = ready[len("READY "):]
            connector = Peer(command(right_name, "connect", address), "connector")
            peers.append(connector)
            labels = ("session-ready", "requests-armed") if scenario == "operations" else ("session-ready",)
            for label in labels:
                first = listener.line(deadline, "EVENT ")
                if first != "EVENT " + label:
                    raise RuntimeError(f"listener: expected event {label}, received {first}")
                second = connector.line(deadline, "EVENT ")
                if second != "EVENT " + label:
                    raise RuntimeError(f"connector: expected event {label}, received {second}")
                listener.go(label); connector.go(label)
            if scenario in ("session-cancel", "concurrent-cancel"):
                for peer in (listener, connector):
                    event = peer.line(deadline, "EVENT ")
                    if event != "EVENT cancels-armed":
                        raise RuntimeError(f"{peer.name}: expected cancellation commit event, received {event}")
                listener.go("cancels-armed"); connector.go("cancels-armed")
                for peer in (listener, connector):
                    event = peer.line(deadline, "EVENT ")
                    if event != "EVENT cancels-acked":
                        raise RuntimeError(f"{peer.name}: expected cancellation acknowledgment event, received {event}")
                listener.go("cancels-acked"); connector.go("cancels-acked")
                for peer in (listener, connector):
                    event = peer.line(deadline, "EVENT ")
                    if event != "EVENT post-cancel-verified":
                        raise RuntimeError(f"{peer.name}: expected post-cancellation operation result, received {event}")
                listener.go("post-cancel-verified"); connector.go("post-cancel-verified")
            if scenario in ("close", "disconnect"):
                for peer in (listener, connector):
                    event = peer.line(deadline, "EVENT ")
                    if event != "EVENT termination-armed":
                        raise RuntimeError(f"{peer.name}: expected termination barrier, received {event}")
                listener.go("termination-armed"); connector.go("termination-armed")
            if scenario not in ("close", "disconnect"):
                if listener.line(deadline, "EVENT ") != "EVENT scenario-done":
                    raise RuntimeError("listener did not reach scenario completion barrier")
                if connector.line(deadline, "EVENT ") != "EVENT scenario-done":
                    raise RuntimeError("connector did not reach scenario completion barrier")
                listener.go("scenario-done"); connector.go("scenario-done")
            listener.finish(scenario, deadline); connector.finish(scenario, deadline)
            print("PASS " + pair)
            return True
        except Exception as exc:
            outputs = "\n".join(f"{p.name} stdout: {p.captured}\nstderr: {p.proc.stderr.read() if p.proc.poll() is not None else '<running>'}" for p in peers)
            raise RuntimeError(f"{pair}: {exc}\n{outputs}") from exc
        finally:
            for p in peers:
                p.stop()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--go", default=os.environ.get("GO", shutil.which("go") or "/usr/local/go/bin/go"))
    parser.add_argument("--cargo", default=os.environ.get("CARGO", shutil.which("cargo") or "cargo"))
    parser.add_argument("--timeout", type=float, default=20)
    parser.add_argument("--scenario", action="append", choices=SCENARIOS, help="limit the run to selected scenarios")
    parser.add_argument("--network", action="append", choices=("tcp", "unix"), help="limit the run to selected networks")
    parser.add_argument("--pair", action="append", choices=("go->go", "rust->rust", "go->rust", "rust->go"), help="limit the run to selected language pairs")
    parser.add_argument("--terminator", action="append", choices=("listen", "connect"), help="limit termination origins")
    parser.add_argument("--inject-mismatch", action="store_true", help="test runner diagnostics by corrupting connector expectation in one operations case")
    args = parser.parse_args()
    if not Path(args.go).exists() and shutil.which(args.go) is None:
        parser.error(f"Go executable not found: {args.go}")
    if shutil.which(args.cargo) is None and not Path(args.cargo).exists():
        parser.error(f"Cargo executable not found: {args.cargo}")
    try:
        check_fixtures()
        with tempfile.TemporaryDirectory(prefix="ezenki-build-") as temp:
            bins = build(args.go, args.cargo, temp)
            count = 0
            pairs = args.pair or ("go->go", "rust->rust", "go->rust", "rust->go")
            networks = args.network or ("tcp", "unix")
            scenarios = args.scenario or SCENARIOS
            if args.inject_mismatch:
                pair = pairs[0]; left, right = pair.split("->"); network = networks[0]
                try:
                    case(bins,left,right,network,"operations",args.timeout,"listen",True)
                except RuntimeError as exc:
                    if "operations" not in str(exc): raise
                    print("PASS runner failure diagnostics: injected expected-payload mismatch returned nonzero")
                    return 0
                raise RuntimeError("injected expected-payload mismatch unexpectedly passed")
            for pair in pairs:
                left, right = pair.split("->")
                for network in networks:
                    for scenario in scenarios:
                        origins = (args.terminator or ("listen", "connect")) if scenario in ("close", "disconnect") else ("listen",)
                        for terminator in origins:
                            case(bins, left, right, network, scenario, args.timeout, terminator)
                            count += 1
            print(f"PASS interoperability matrix: {count} cases")
    except Exception as exc:
        print(str(exc), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
