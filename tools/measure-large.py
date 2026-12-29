#!/usr/bin/env python3
"""Measures flinktop on a cluster with 100 TaskManagers and 100 jobs, and on a job with a vertex
of 1,000 subtasks: how long it takes, its memory, and what it costs the JobManager.

usage: tools/measure-large.py <flinktop binary> <flink image>

All TaskManagers share one JVM, and docker needs about 6 GB for them. Takes about 5 minutes.
It takes no address, so that it can never act on a real cluster.

Needs Linux with tmux and a docker of its own, not one on another machine.
"""

import asyncio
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
from pathlib import Path

JDK_IMAGE = "eclipse-temurin:17-jdk"
OPENED = ["java.lang", "java.net", "java.io", "java.nio", "java.text", "java.time", "java.util",
          "java.util.concurrent", "java.util.concurrent.atomic", "java.util.concurrent.locks",
          "java.lang.reflect", "sun.nio.ch"]
ROUND_TRIPS = (0, 5, 30)  # Milliseconds added to each.
ALL_CHECKED = 10  # Seconds.
VIEW_OPENED = 3
MEMORY = 50  # MB.
failures = []


def run(*command, check=True):
    done = subprocess.run(command, capture_output=True, text=True)
    if check and done.returncode:
        raise RuntimeError(f"{' '.join(command[:4])}: {done.stderr.strip()[-600:]}")
    return done.stdout


def report(what, value, unit, limit=None):
    is_ok = limit is None or value <= limit
    if not is_ok:
        failures.append(what)
    of = "" if limit is None else f" of {limit}"
    print(f"{'ok  ' if is_ok else 'FAIL'} {what}: {value:.1f} {unit}{of}", flush=True)


def wait_for(what, is_there, limit, step=0.03):
    start = time.monotonic()
    while time.monotonic() - start < limit:
        try:
            if is_there():
                return time.monotonic() - start
        except OSError:
            pass
        time.sleep(step)
    raise RuntimeError(f"no {what} within {limit} s")


class Cluster:
    def __init__(self, image, folder, nodes, jobs, wide, heap):
        self.jobmanager = f"flinktop-large-{uuid.uuid4().hex[:8]}"
        self.taskmanagers = f"{self.jobmanager}-tm"
        self.arguments = [str(number) for number in (nodes, jobs, wide)]
        self.image, self.folder, self.heap = image, folder, heap

    def __enter__(self):
        try:
            self.start()
        except BaseException:
            self.__exit__()
            raise
        return self

    def __exit__(self, *_):
        run("docker", "rm", "-f", "-v", self.jobmanager, self.taskmanagers, check=False)

    def start(self):
        # The jobs are on the class path of both, which saves an upload for each.
        create = ["docker", "create", "--name"]
        properties = 'export FLINK_PROPERTIES="jobmanager.rpc.address: $(hostname -i)"'
        run(*create, self.jobmanager, self.image, "sh", "-c",
            f"{properties}; exec /docker-entrypoint.sh jobmanager")
        run("docker", "cp", f"{self.folder}/large.jar", f"{self.jobmanager}:/opt/flink/lib/")
        run("docker", "start", self.jobmanager)
        self.address = run(
            "docker", "inspect", "-f",
            "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", self.jobmanager).strip()
        wait_for("JobManager", lambda: self.get("/overview"), 60)
        opened = [f"--add-opens=java.base/{package}=ALL-UNNAMED" for package in OPENED]
        run(*create, self.taskmanagers, "--entrypoint", "java", self.image, f"-Xmx{self.heap}m",
            "-Xss256k", "-XX:+UseParallelGC", *opened, "-cp", "/opt/flink/lib/*", "Large",
            self.address, *self.arguments)
        run("docker", "cp", f"{self.folder}/large.jar", f"{self.taskmanagers}:/opt/flink/lib/")
        run("docker", "start", self.taskmanagers)
        wait_for("running jobs", self.is_running, 200, 1)
        # Until then the tasks still start, which would count as load.
        time.sleep(20)

    def get(self, path):
        with urllib.request.urlopen(f"http://{self.address}:8081{path}", timeout=5) as answer:
            return json.load(answer)

    def is_running(self):
        jobs = self.get("/jobs/overview")["jobs"]
        nodes, narrow, wide = map(int, self.arguments)
        tasks = [job["tasks"]["running"] == job["tasks"]["total"] for job in jobs]
        return len(jobs) == narrow + (wide > 0) and all(tasks)

    def cpu(self):
        return cpu_time(run("docker", "exec", self.jobmanager, "cat", "/proc/1/stat"))


def cpu_time(stat):
    fields = stat.rsplit(")", 1)[1].split()
    return (int(fields[11]) + int(fields[12])) / 100


def slow_down(address, milliseconds):
    """Passes connections on to Flink and holds each answer back. Returns the port."""

    async def pass_on(source, sink, delay):
        queue = asyncio.Queue()

        async def write():
            while item := await queue.get():
                due, data = item
                await asyncio.sleep(due - time.monotonic())
                sink.write(data)
            sink.close()

        writer = asyncio.create_task(write())
        try:
            while data := await source.read(1 << 16):
                queue.put_nowait((time.monotonic() + delay, data))
        finally:
            queue.put_nowait(None)
            await writer

    async def connect(source, sink):
        flink_source, flink_sink = await asyncio.open_connection(address, 8081)
        await asyncio.gather(
            pass_on(source, flink_sink, 0), pass_on(flink_source, sink, milliseconds / 1000),
            return_exceptions=True)

    async def serve():
        server = await asyncio.start_server(connect, "127.0.0.1", 0)
        port.append(server.sockets[0].getsockname()[1])
        is_ready.set()
        await server.serve_forever()

    port, is_ready = [], threading.Event()
    threading.Thread(target=lambda: asyncio.run(serve()), daemon=True).start()
    is_ready.wait()
    return port[0]


class Flinktop:
    def __init__(self, binary, cluster, milliseconds):
        self.cluster, self.session = cluster, f"{cluster.jobmanager}-{milliseconds}"
        port = slow_down(cluster.address, milliseconds)
        run("tmux", "-u", "new-session", "-d", "-s", self.session, "-x", "170", "-y", "130",
            f"exec {shlex.quote(binary)} --url http://127.0.0.1:{port} --lang en")
        self.pid = run("tmux", "display", "-p", "-t", self.session, "#{pane_pid}").strip()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        run("tmux", "kill-session", "-t", self.session, check=False)

    def press(self, *keys):
        run("tmux", "send-keys", "-t", self.session, *keys)

    def until(self, pattern, limit=60):
        def is_shown():
            shown = run("tmux", "capture-pane", "-p", "-t", self.session)
            return re.search(pattern, shown, re.M)

        return wait_for(pattern, is_shown, limit)

    def report_load(self, view, idle=None):
        def cpu():
            return cpu_time(Path(f"/proc/{self.pid}/stat").read_text())

        own, start = cpu(), time.monotonic()
        jobmanager = jobmanager_load(self.cluster, 12)
        own = (cpu() - own) / (time.monotonic() - start) * 100
        memory = re.search(r"VmHWM:\s+(\d+)", Path(f"/proc/{self.pid}/status").read_text())[1]
        report(f"{view}, most memory", int(memory) / 1024, "MB", MEMORY)
        report(f"{view}, CPU of flinktop", own, "% of a core")
        report(f"{view}, CPU of the JobManager", jobmanager, "% of a core")


def jobmanager_load(cluster, seconds):
    before, start = cluster.cpu(), time.monotonic()
    time.sleep(seconds)
    return (cluster.cpu() - before) / (time.monotonic() - start) * 100


def measure_many(binary, cluster):
    report("without flinktop, CPU of the JobManager", jobmanager_load(cluster, 12), "% of a core")
    for milliseconds in ROUND_TRIPS:
        at = f"+{milliseconds} ms"
        with Flinktop(binary, cluster, milliseconds) as flinktop:
            start = time.monotonic()
            flinktop.until("DIAG")
            flinktop.press("Tab", "Tab")
            flinktop.until("100 of 100 jobs checked, 101 nodes checked")
            report(f"{at}: all jobs and nodes checked", time.monotonic() - start, "s", ALL_CHECKED)
            flinktop.press("BTab", "BTab")
            flinktop.until("DIAG")
            flinktop.report_load(f"{at}: Jobs")
            flinktop.press("Tab")
            time.sleep(3)
            flinktop.press("BTab")
            flinktop.until("DIAG")
            flinktop.press("Enter")
            report(f"{at}: a job opened after it", flinktop.until("1 Vertices"), "s", VIEW_OPENED)
        with Flinktop(binary, cluster, milliseconds) as flinktop:
            flinktop.until("any key to go on|DIAG")
            # At once, or the nodes are already there from the background.
            flinktop.press("Space", "Tab")
            took = flinktop.until(r"tm-99 .* [MG]B /")
            report(f"{at}: Cluster opened at the start", took, "s", VIEW_OPENED)


def measure_wide(binary, cluster):
    for milliseconds in ROUND_TRIPS:
        at = f"+{milliseconds} ms"
        with Flinktop(binary, cluster, milliseconds) as flinktop:
            flinktop.until("DIAG")
            flinktop.press("Enter")
            took = flinktop.until("1 Vertices")
            report(f"{at}: the job of 1,000 subtasks opened", took, "s", VIEW_OPENED)
            flinktop.press("j", "]")
            took = flinktop.until("of 1000, PgUp")
            report(f"{at}: its subtasks opened", took, "s", VIEW_OPENED)
            flinktop.report_load(f"{at}: subtasks")


def compile_jobs(image, folder):
    shutil.copy(Path(__file__).with_name("Large.java"), folder)
    container = f"flinktop-large-lib-{uuid.uuid4().hex[:8]}"
    try:
        run("docker", "create", "--name", container, image)
        run("docker", "cp", f"{container}:/opt/flink/lib", f"{folder}/lib")
    finally:
        run("docker", "rm", "-v", container, check=False)
    build = f"flinktop-large-build-{uuid.uuid4().hex[:8]}"
    # Flink 1.20 may run on Java 11.
    script = ("cd /work && javac -nowarn --release 11 -cp 'lib/*' -d classes Large.java"
              " && jar cf large.jar -C classes .")
    try:
        # Copied, as docker may run on another machine or see other folders.
        run("docker", "create", "--name", build, JDK_IMAGE, "sh", "-c", script)
        run("docker", "cp", folder, f"{build}:/work")
        run("docker", "start", "-a", build)
        run("docker", "cp", f"{build}:/work/large.jar", folder)
    finally:
        run("docker", "rm", "-f", "-v", build, check=False)


def main():
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    binary, image = sys.argv[1:]
    for tool in ("docker", "tmux"):
        if not shutil.which(tool):
            sys.exit(f"{tool} is missing")
    for number in (signal.SIGTERM, signal.SIGHUP):
        signal.signal(number, lambda *_: sys.exit(1))
    with tempfile.TemporaryDirectory() as folder:
        compile_jobs(image, folder)
        with Cluster(image, folder, 100, 100, 0, heap=1400) as cluster:
            measure_many(binary, cluster)
        with Cluster(image, folder, 10, 0, 1000, heap=1000) as cluster:
            measure_wide(binary, cluster)
    sys.exit(bool(failures))


if __name__ == "__main__":
    main()
