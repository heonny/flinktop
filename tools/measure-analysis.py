#!/usr/bin/env python3
"""Causes each kind of problem that flinktop diagnoses and measures when Analysis names it.

usage: tools/measure-analysis.py <flinktop binary> <flink image> [problem ...]

Every problem gets a cluster of its own, four at a time, and all of them take about 6 minutes.
It takes no address, so that it can never act on a real cluster.

Needs docker, tmux, and a host that reaches containers by address, as Linux does.
"""

import json
import re
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import NamedTuple

AT_ONCE = 4
STOPPING = threading.Event()
JDK_IMAGE = "eclipse-temurin:17-jdk"
# Flink's image runs as a user of its own, who may write there.
CHECKPOINTS = "/tmp/checkpoints"
STORED = f"-Dexecution.checkpointing.storage=filesystem -Dexecution.checkpointing.dir=file://{CHECKPOINTS}"


class Problem(NamedTuple):
    expected: str  # In the list of Analysis.
    limit: int  # Seconds from the start of flinktop, or from `event`.
    ready: str = "FAILED"  # What Flink has to know before flinktop starts.
    job: str = ""  # Arguments of Trouble.java, if not the name of the problem.
    options: str = ""  # Of `flink run`.
    config: str = ""
    docker: str = ""  # Options for the TaskManager.
    event: str = ""  # Docker command for the TaskManager while flinktop runs.


KNOWN = 10
CONFIRMED = 30  # A bottleneck has to last 20 seconds.
DOWN = "The job went down: "
SMALL_METASPACE = "taskmanager.memory.jvm-metaspace.size: 128m"
PROBLEMS = {
    "heap": Problem(DOWN + "out of JVM heap", KNOWN),
    # The TaskManager goes down as well, sometimes before it reports why.
    "metaspace": Problem(
        DOWN + "(out of JVM metaspace|a TaskManager was lost)", KNOWN, config=SMALL_METASPACE
    ),
    "direct": Problem(DOWN + "out of direct memory", KNOWN),
    "threads": Problem(DOWN + "no more threads allowed", KNOWN, docker="--pids-limit 250"),
    "buffers": Problem(
        DOWN + "not enough network buffers",
        KNOWN,
        job="quiet 60",
        config="taskmanager.memory.network.min: 4m\ntaskmanager.memory.network.max: 4m\n"
        "taskmanager.numberOfTaskSlots: 60",
    ),
    "checkpoints": Problem(
        DOWN + "too many failed checkpoints",
        KNOWN,
        options=f"-Drestart-strategy.type=none -Dexecution.checkpointing.interval=1s {STORED}",
    ),
    "slots": Problem(
        DOWN + "not enough slots", KNOWN, job="quiet 9", config="slot.request.timeout: 8000"
    ),
    "lost": Problem(DOWN + "a TaskManager was lost", KNOWN),
    "external": Problem(DOWN + "could not reach another system", KNOWN),
    "other": Problem(DOWN + "see the exception", KNOWN),
    "failing": Problem(
        "It cannot save the point it would recover from",
        KNOWN,
        ready="CHECKPOINT FAILED",
        options="-Dexecution.checkpointing.interval=2s "
        f"-Dexecution.checkpointing.tolerable-failed-checkpoints=1000 {STORED}",
    ),
    "neartimeout": Problem(
        "It takes very long to save its recovery point",
        KNOWN,
        ready="CHECKPOINT COMPLETED",
        options="-Dexecution.checkpointing.interval=9s -Dexecution.checkpointing.timeout=10s",
    ),
    "backtoback": Problem(
        "It is saving its recovery point almost all the time",
        KNOWN,
        ready="CHECKPOINT COMPLETED",
        options="-Dexecution.checkpointing.interval=1s",
    ),
    "bottleneck": Problem("#2: It cannot keep up", CONFIRMED, ready="MEASURED"),
    "bursts": Problem(
        "#1: Something holds back its data",
        CONFIRMED,
        ready="MEASURED",
        config="taskmanager.memory.segment-size: 4kb",
    ),
    "heapfull": Problem("Its memory stays full", 85, ready="Heap"),
    "metafull": Problem(
        "Its memory for program code is nearly full",
        KNOWN,
        ready="Metaspace",
        config=SMALL_METASPACE,
    ),
    "silent": Problem("It does not respond", 55, ready="RUNNING", event="pause"),
    # Flink needs up to 50 seconds to give it up.
    "disappeared": Problem("A TaskManager disappeared", 70, ready="RUNNING", event="kill"),
}


def pause(seconds):
    if STOPPING.wait(seconds):
        raise RuntimeError("stopped")


def run(*command, check=True):
    if check:
        pause(0)
    done = subprocess.run(command, capture_output=True, text=True, timeout=120)
    if check and done.returncode:
        raise RuntimeError(f"{' '.join(command[:3])}: {done.stderr.strip()[-500:]}")
    return done.stdout


def wait_for(what, is_there, seconds=150):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        try:
            if found := is_there():
                return found
        except (OSError, KeyError, IndexError, ValueError):
            pass  # Not up yet, or it has nothing to report yet.
        pause(0.4)
    raise RuntimeError(f"it never came to: {what}")


def compile_job(image, folder):
    """Flink's image has no compiler, and the JDK's has no Flink."""
    names = [f"flinktop-measure-{uuid.uuid4().hex[:8]}" for _ in range(2)]
    flink, jdk = names
    source = Path(__file__).with_name("Trouble.java")
    try:
        run("docker", "create", "--name", flink, image)
        run("docker", "cp", f"{flink}:/opt/flink/lib", folder)
        run("docker", "run", "-d", "--name", jdk, JDK_IMAGE, "sleep", "300")
        run("docker", "cp", f"{folder}/lib", f"{jdk}:/lib-flink")
        run("docker", "cp", str(source), f"{jdk}:/Trouble.java")
        run("docker", "exec", jdk, "sh", "-ec",
            # Flink 1.x has these interfaces outside of `legacy`, and may run on Java 8.
            "jar tf /lib-flink/flink-dist-*.jar | grep -q /source/legacy/SourceFunction "
            "|| sed -i 's/\\.legacy\\././' /Trouble.java; "
            "mkdir /out; javac -nowarn --release 8 -cp '/lib-flink/*' -d /out /Trouble.java; "
            "jar cfe /trouble.jar Trouble -C /out .")
        run("docker", "cp", f"{jdk}:/trouble.jar", folder)
    finally:
        run("docker", "rm", "-f", "-v", *names, check=False)
    return f"{folder}/trouble.jar"


class Cluster:
    def __init__(self, image, jar, name):
        self.problem = PROBLEMS[name]
        self.job = self.problem.job or name
        self.image, self.jar = image, jar
        prefix = f"flinktop-measure-{uuid.uuid4().hex[:8]}"
        self.jobmanager, self.taskmanager = f"{prefix}-jobmanager", f"{prefix}-taskmanager"

    def start(self):
        def start(name, role, address, *options):
            properties = f"jobmanager.rpc.address: {address}\n{self.problem.config}"
            run("docker", "run", "-d", "--name", name, *options, self.image, "sh", "-c",
                f'export FLINK_PROPERTIES="{properties}"; exec /docker-entrypoint.sh {role}')

        start(self.jobmanager, "jobmanager", "$(hostname -i)")
        self.address = run(
            "docker", "inspect", "-f",
            "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", self.jobmanager).strip()
        start(self.taskmanager, "taskmanager", self.address, *self.problem.docker.split())
        wait_for("a TaskManager", lambda: self.get("/overview")["taskmanagers"])
        run("docker", "cp", self.jar, f"{self.jobmanager}:/tmp/trouble.jar")
        submitted = run("docker", "exec", self.jobmanager, "./bin/flink", "run", "-d",
                        *self.problem.options.split(), "/tmp/trouble.jar", *self.job.split())
        self.jid = re.search("JobID ([0-9a-f]{32})", submitted)[1]

    def remove(self):
        # Docker does not kill a paused container.
        run("docker", "unpause", self.taskmanager, check=False)
        run("docker", "rm", "-f", "-v", self.jobmanager, self.taskmanager, check=False)

    def get(self, path):
        with urllib.request.urlopen(f"http://{self.address}:8081{path}", timeout=5) as answer:
            return json.load(answer)

    def has_state(self, state):
        job = self.get(f"/jobs/{self.jid}")
        # A job says RUNNING before its tasks do.
        parts = job["vertices"] if state == "RUNNING" else []
        return job["state"] == state and all(part["status"] == state for part in parts)

    def has_checkpoint(self, status):
        # A failed one is counted some seconds before it is listed.
        history = self.get(f"/jobs/{self.jid}/checkpoints")["history"]
        return any(checkpoint["status"] == status for checkpoint in history)

    def is_full(self, memory):
        taskmanager = self.get("/taskmanagers")["taskmanagers"][0]["id"]
        used, most = (f"Status.JVM.Memory.{memory}.{what}" for what in ("Used", "Max"))
        metrics = self.get(f"/taskmanagers/{taskmanager}/metrics?get={used},{most}")
        values = {metric["id"]: float(metric["value"]) for metric in metrics}
        return values[used] > values[most] * 0.91

    def cause(self, name):
        if name in ("checkpoints", "failing"):
            wait_for("a checkpoint", lambda: self.has_checkpoint("COMPLETED"))
            run("docker", "exec", "--user", "0", self.jobmanager, "sh", "-c",
                f"chown -R root {CHECKPOINTS} && chmod -R 555 {CHECKPOINTS}")
        elif name == "lost":
            wait_for("RUNNING", lambda: self.has_state("RUNNING"))
            run("docker", "kill", self.taskmanager)
        ready = self.problem.ready
        if ready == "MEASURED":
            wait_for("RUNNING", lambda: self.has_state("RUNNING"))
            # Flink has no load of a job in its first seconds, which would count as time that
            # flinktop took.
            pause(30)
        elif ready.startswith("CHECKPOINT "):
            wait_for(ready, lambda: self.has_checkpoint(ready.split()[1]))
        elif ready in ("Heap", "Metaspace"):
            wait_for(f"a full {ready}", lambda: self.is_full(ready))
        else:
            wait_for(ready, lambda: self.has_state(ready))


def measure(binary, image, jar, name):
    cluster = Cluster(image, jar, name)
    problem = cluster.problem
    session = cluster.jobmanager

    def screen():
        return run("tmux", "capture-pane", "-p", "-t", session)

    def press(*keys):
        run("tmux", "send-keys", "-t", session, *keys)
        pause(0.3)

    def named():
        shown = screen()
        # The list of jobs names problems too.
        if not re.search(r"WHERE\s+PROBLEM", shown):
            return None
        # One that is still being checked has another mark.
        lines = [line for line in shown.splitlines() if "●" in line]
        return next(filter(None, (re.search(problem.expected, line) for line in lines)), None)

    try:
        cluster.start()
        cluster.cause(name)
        run("tmux", "-u", "new-session", "-d", "-s", session, "-x", "120", "-y", "40",
            f"{shlex.quote(binary)} --url http://{cluster.address}:8081 --lang en; echo HAS QUIT; sleep 300")
        start = time.monotonic()
        pause(0.5)
        # Any key skips the start screen.
        press("Space")
        press("Tab", "Tab")
        if problem.event:
            # It has to have seen the TaskManager before.
            pause(12)
            run("docker", problem.event, cluster.taskmanager)
            start = time.monotonic()
        while True:
            found = named()
            took = time.monotonic() - start
            if took > problem.limit:
                return f"FAIL {name}: not named within {problem.limit} s\n{screen()}"
            if found:
                return f"ok   {name}: {took:.1f} s of {problem.limit}, {found[0]}"
            pause(0.2)
    except Exception as error:
        return f"FAIL {name}: {error}"
    finally:
        cluster.remove()
        run("tmux", "kill-session", "-t", session, check=False)


def stop(*_):
    # Every thread removes its own cluster, which a second signal must not cut short.
    for number in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        signal.signal(number, signal.SIG_IGN)
    STOPPING.set()
    sys.exit(1)


def main():
    if len(sys.argv) < 3 or not set(sys.argv[3:]) <= set(PROBLEMS):
        sys.exit(f"{__doc__}\nProblems: {' '.join(PROBLEMS)}")
    binary, image, *names = sys.argv[1:]
    for tool in ("docker", "tmux"):
        if not shutil.which(tool):
            sys.exit(f"{tool} is missing")
    for number in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        signal.signal(number, stop)
    has_failed = False
    with tempfile.TemporaryDirectory() as folder, ThreadPoolExecutor(AT_ONCE) as pool:
        jar = compile_job(image, folder)
        for result in pool.map(lambda name: measure(binary, image, jar, name), names or PROBLEMS):
            print(result, flush=True)
            has_failed |= result.startswith("FAIL")
    sys.exit(has_failed)


if __name__ == "__main__":
    main()
