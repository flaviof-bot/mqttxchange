"""Shared scenario API: real Mosquitto containers, condition waits, byte transcripts.

All subprocess/network waits have deadlines. Poll intervals only back off a condition
check; no fixed sleep is used to declare readiness, delivery, or recovery.
"""
import http.client
import json
import os
from pathlib import Path
import re

import socket
import subprocess
import threading
import time
import uuid


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def command(argv, timeout=30, check=True, visible=False, **kwargs):
    if "input" not in kwargs:
        kwargs.setdefault("stdin", subprocess.DEVNULL)
    result = subprocess.run([str(a) for a in argv], timeout=timeout, text=True,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, **kwargs)
    if visible:
        print(result.stdout + result.stderr, end="", flush=True)
    if check and result.returncode:
        raise AssertionError(f"command failed ({result.returncode}): {argv}\n{result.stdout}{result.stderr}")
    return result


def wait_for(description, condition, timeout=15):
    deadline = time.monotonic() + timeout
    event = threading.Event()
    while True:
        value = condition()
        if value:
            return value
        remaining = deadline - time.monotonic()
        require(remaining > 0, f"timeout ({timeout}s) waiting for {description}")
        event.wait(min(0.05, remaining))


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class Subscriber:
    """Capture hex payloads and subscriber-side timestamps; SUBACK is a barrier."""
    def __init__(self, stack, broker, topic, name):
        self.stack = stack
        self.name = name
        self.rows = []
        self.errors = []
        self.ready = threading.Event()
        self.changed = threading.Condition()
        self.raw = (stack.directory / f"{name}.log").open("w")
        argv = [stack.engine, "exec", "-t", stack.client, "mosquitto_sub", "-h", "127.0.0.1",
                "-p", str(stack.ports[broker])] + [
            "-t", topic, "-q", "1", "-d", "-F", "MSG:%U\t%t\t%x", "-W", "270"]
        self.process = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                        text=True, bufsize=1, stdin=subprocess.DEVNULL)
        stack.subscribers.append(self)
        self.reader = threading.Thread(target=self._read, daemon=True)
        self.reader.start()
        wait_for(f"{name} SUBACK", self._ready, 10)

    def _ready(self):
        require(self.process.poll() is None, f"subscriber {self.name} exited before SUBACK")
        return self.ready.is_set()

    def _read(self):
        assert self.process.stdout is not None
        for line in self.process.stdout:
            self.raw.write(line)
            self.raw.flush()
            if "received SUBACK" in line:
                self.ready.set()
            if line.startswith("MSG:"):
                try:
                    timestamp, topic, payload = line[4:].rstrip("\r\n").split("\t", 2)
                    with self.changed:
                        self.rows.append((float(timestamp), topic, bytes.fromhex(payload)))
                        self.changed.notify_all()
                except ValueError as error:
                    self.errors.append(f"malformed subscriber record: {line!r}: {error}")

    def count(self, count, timeout=15):
        def arrived():
            require(not self.errors, str(self.errors))
            require(self.process.poll() is None, f"subscriber {self.name} exited")
            return len(self.rows) >= count
        wait_for(f"{self.name}: {count} messages (currently {len(self.rows)})", arrived, timeout)

    def exact(self, expected):
        require(not self.errors, str(self.errors))
        actual = [(topic, payload) for _, topic, payload in self.rows]
        require(actual == expected, f"{self.name} exact transcript: expected {expected!r}, got {actual!r}")

    def no_extra(self, duration=0.3):
        # A bounded negative observation, NOT a readiness/delivery sleep.
        with self.changed:
            count = len(self.rows)
            extra = self.changed.wait_for(lambda: len(self.rows) != count, timeout=duration)
        require(not extra, f"{self.name}: unexpected extra delivery: {self.rows[count:]!r}")
        require(self.process.poll() is None, f"subscriber {self.name} exited during observation")

    def close(self):
        if self.process.poll() is None:
            self.process.terminate()
        try:
            self.process.wait(timeout=3)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait(timeout=3)
        self.reader.join(timeout=3)
        self.raw.close()


class Stack:
    def __init__(self, directory, engine, binary, image, broker_image, keep=False):
        self.directory = directory
        directory.mkdir(parents=True, exist_ok=True)
        directory.chmod(0o755)  # broker config readable by the container's unprivileged user
        self.engine, self.binary, self.image = engine, binary, image
        self.broker_image, self.keep = broker_image, keep
        self.prefix = "mqttx-e2e-" + uuid.uuid4().hex[:10]
        self.containers = []
        self.brokers = {}
        self.ports = {}
        self.subscribers = []
        self.process = None
        self.process_log = None
        self.http_port = free_port()
        self.monitor_stop = threading.Event()
        self.monitor_thread = None
        self.monitor_errors = []
        self.samples = []
        self.client = self.prefix + "-client"

    def engine_command(self, *args, **kwargs):
        return command([self.engine, *args], **kwargs)

    def add_container(self, name, *args):
        # Register before run: timeout/interrupt may follow actual daemon creation.
        self.containers.append(name)
        self.engine_command("run", "-d", "--name", name, "--stop-timeout", "1", "--network", "host", *args)

    def setup(self, count, rules, policies=None, extra_args=()):
        policies = policies or {}
        configs = []
        for number in range(1, count + 1):
            broker = f"B{number}"
            port = free_port()
            self.ports[broker] = port
            name = self.prefix + "-" + broker.lower()
            self.brokers[broker] = name
            config = self.directory / f"{broker}.conf"
            config.write_text(f"listener {port} 127.0.0.1\nallow_anonymous true\npersistence false\nlog_type all\n")
            self.add_container(name, "-v", f"{config}:/mosquitto/config/mosquitto.conf:ro,Z", self.broker_image)
            configs.append(dict(name=broker, host="127.0.0.1", port=port, **policies.get(broker, {})))
        self.add_container(self.client, "--entrypoint", "tail", self.broker_image, "-f", "/dev/null")
        for broker in self.brokers:
            wait_for(f"{broker} MQTT accepts QoS1 publication", lambda b=broker:
                     command(self.client_command("mosquitto_pub", b) + ["-t", "harness/ready", "-m", "ready", "-q", "1"],
                             timeout=3, check=False).returncode == 0)
        (self.directory / "brokers.yaml").write_text(json.dumps({"brokers": configs}))
        (self.directory / "rules.yaml").write_text(json.dumps({"rules": rules}))
        runtime = self.directory / "runtime"
        runtime.mkdir(mode=0o750)
        args = ["--brokers", str(self.directory / "brokers.yaml"), "--rules", str(self.directory / "rules.yaml"),
                "--status-socket", str(runtime / "status.sock"), "--metrics-listen", f"127.0.0.1:{self.http_port}",
                "--client-id-prefix", self.prefix, "--log-level", "info", "--drain-timeout", "1s",
                *extra_args]
        if self.binary:
            self.process_log = (self.directory / "mqttxchange.log").open("w")
            self.process = subprocess.Popen([self.binary, *args], stdout=self.process_log, stderr=subprocess.STDOUT,
                                            stdin=subprocess.DEVNULL, start_new_session=True)
        else:
            self.app_container = self.prefix + "-app"
            self.add_container(self.app_container, "-v", f"{self.directory}:{self.directory}:Z", self.image, *args)
        wait_for("mqttxchange /readyz=200 (http-metrics is required)", lambda: self.http("/readyz")[0] == 200, 20)
        # /readyz proves connection, not SUBACK. Every ingress session must admit
        # publishes before a scenario can send traffic; output-only logs cannot count.
        expected = {}
        for rule in rules:
            broker = rule["in"]
            expected[broker] = expected.get(broker, 0) + 1 if policies.get(broker, {}).get("unique") else 1

        def subscriptions_acknowledged():
            acknowledged = {broker: set() for broker in expected}
            for line in self.log().splitlines():
                if "subscriptions acknowledged; publish admission enabled" not in line:
                    continue
                match = re.search(r"\bbroker=(\S+) session=(\S+)", line)
                if match and match[1] in acknowledged:
                    acknowledged[match[1]].add(match[2])
            return all(len(acknowledged[broker]) >= count for broker, count in expected.items())

        wait_for(f"bridge subscriptions acknowledged ({expected})", subscriptions_acknowledged, 20)
        require(self.http("/healthz")[0] == 200, "startup healthz != 200")

    def client_command(self, tool, broker):
        return [self.engine, "exec", "-i", self.client, tool, "-h", "127.0.0.1", "-p", str(self.ports[broker])]

    def publish(self, broker, topic, payloads):
        values = [str(value) for value in payloads]
        require(all("\n" not in value for value in values), "line publisher cannot accept embedded newline")
        command(self.client_command("mosquitto_pub", broker) + ["-t", topic, "-q", "1", "-l"],
                input="\n".join(values) + "\n", timeout=10)

    def subscribe(self, broker, topic="#", name=None):
        sub = Subscriber(self, broker, topic, name or broker)
        return sub

    def http(self, path):
        connection = http.client.HTTPConnection("127.0.0.1", self.http_port, timeout=2)
        try:
            connection.request("GET", path)
            response = connection.getresponse()
            return response.status, response.read().decode()
        except (OSError, http.client.HTTPException):
            return 0, "connection failed"
        finally:
            connection.close()

    def status(self):
        code, body = self.http("/status")
        require(code == 200, f"/status returned {code}: {body}")
        return json.loads(body)

    def cli_status(self):
        args = ["--status-socket", str(self.directory / "runtime/status.sock"), "status", "--json"]
        argv = [self.binary, *args] if self.binary else [self.engine, "exec", self.app_container, "mqttxchange", *args]
        result = json.loads(command(argv).stdout)
        (self.directory / "cli-status.json").write_text(json.dumps(result, indent=2))
        return result

    def metric(self, family):
        code, body = self.http("/metrics")
        require(code == 200, f"/metrics returned {code}")
        (self.directory / "metrics.txt").write_text(body)
        values = [float(line.rsplit(" ", 1)[1]) for line in body.splitlines()
                  if line.startswith(family + "{") or line.startswith(family + " ")]
        require(values, f"missing metric {family}")
        return sum(values)

    def log(self):
        if not self.binary:
            result = self.engine_command("logs", self.app_container)
            return result.stdout + result.stderr
        return (self.directory / "mqttxchange.log").read_text()

    def connects(self, broker):
        return sum(row["since_boot"]["connects"] for row in self.status()["sessions"] if row["broker"] == broker)

    def depth(self, broker):
        return sum(row["since_boot"]["current_queue_depth"] for row in self.status()["sessions"] if row["broker"] == broker)

    def stop_broker(self, broker):
        self.engine_command("stop", "--time", "1", self.brokers[broker], timeout=10)

    def start_broker(self, broker):
        self.engine_command("start", self.brokers[broker], timeout=10)

    def monitor(self):
        def sample():
            while not self.monitor_stop.is_set():
                health = self.http("/healthz")[0]
                ready = self.http("/readyz")[0]
                alive = self.process.poll() is None if self.process else self.engine_command(
                    "inspect", "--format", "{{.State.Running}}", self.app_container).stdout.strip() == "true"
                self.samples.append((time.monotonic(), health, ready, alive))
                if health != 200 or not alive:
                    self.monitor_errors.append(f"health={health}, process_alive={alive}")
                self.monitor_stop.wait(0.05)
        self.monitor_thread = threading.Thread(target=sample, daemon=True)
        self.monitor_thread.start()
        wait_for("first health monitor sample", lambda: self.samples)

    def check_monitor(self):
        require(not self.monitor_errors, f"continuous health monitor failed: {self.monitor_errors}")
        if self.monitor_thread:
            require(self.monitor_thread.is_alive(), "health monitor unexpectedly stopped")

    def finish(self):
        self.monitor_stop.set()
        if self.monitor_thread:
            self.monitor_thread.join(timeout=5)
            (self.directory / "health.json").write_text(json.dumps(self.samples))
        errors = []
        # Always collect all owned logs, even after partial startup or an interrupt.
        for name in self.containers:
            try:
                result = self.engine_command("logs", name, check=False, timeout=5)
                (self.directory / f"{name}.log").write_text(result.stdout + result.stderr)
            except Exception as error:
                errors.append(str(error))
        for sub in self.subscribers:
            try:
                sub.close()
            except Exception as error:
                errors.append(str(error))
        if self.keep:
            (self.directory / "keep.json").write_text(json.dumps({"engine": self.engine, "containers": self.containers,
                "pid": self.process.pid if self.process else None, "http_port": self.http_port}, indent=2))
            print(f"--keep: stack retained; cleanup manifest: {self.directory / 'keep.json'}", flush=True)
        else:
            if self.process and self.process.poll() is None:
                self.process.terminate()
                try:
                    self.process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    self.process.kill()
                    self.process.wait(timeout=3)

            for name in reversed(self.containers):
                try:
                    self.engine_command("rm", "-f", name, timeout=10)
                except Exception as error:
                    errors.append(str(error))
        if self.process_log:
            self.process_log.close()
        require(not errors, f"cleanup/collection errors: {errors}")


def chain(count, prefix=False, topic="test/data"):
    return [dict({"in": f"B{i}", "out": f"B{i+1}", "topic": topic},
                 **({"prefix": f"{i}>"} if prefix else {})) for i in range(1, count)]


def transcript(topic, values):
    return [(topic, str(value).encode()) for value in values]


def single_rule_counts(stack, forwarded, drops):
    report = stack.cli_status()
    require(report["source"] == "live", "status fell back to a stale snapshot")
    raw = report
    require(len(raw["rules"]) == 1, "expected exactly one rule row")
    counts = raw["rules"][0]["since_boot"]
    require(counts["forwarded"] == forwarded, f"status forwarded: {counts}")
    require(counts["dropped_queue_full"] == drops, f"status drops: {counts}")
    require(stack.metric("mqttxchange_rule_forwarded_total") == forwarded, "metrics forwarded mismatch")
    require(stack.metric("mqttxchange_rule_dropped_queue_full_total") == drops, "metrics drops mismatch")
    return counts
