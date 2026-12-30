#!/usr/bin/env python3
"""Takes the screenshots of README and GUIDE again, with the jobs of Demo.java.

usage: tools/screenshots.py <flinktop binary for Linux> <Chrome>

Starts a Flink cluster of its own in docker and removes it. Takes about 4 minutes. flinktop runs
in a container too, so this also works on macOS.
"""

import html
import re
import subprocess
import sys
import tempfile
import time
import unicodedata
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
FLINK = "flink:2.3"
NETWORK = "flinktop-demo"
NODES = ["jobmanager", "taskmanager-1", "taskmanager-2"]
TERMINAL = "flinktop-demo-terminal"
COLUMNS = 120
# The width of a character of Menlo at 14px.
CELL = 8.43
JOBS = ["import", "stock", "tracking", "fraud", "returns", "enrichment"]
CONFIG = """jobmanager.rpc.address: jobmanager
taskmanager.numberOfTaskSlots: 5
taskmanager.memory.process.size: 1400m
taskmanager.memory.segment-size: 4kb
restart-strategy.type: exponential-delay
restart-strategy.exponential-delay.initial-backoff: 15 s
restart-strategy.exponential-delay.max-backoff: 30 s
execution.checkpointing.dir: file:///tmp/checkpoints
execution.checkpointing.savepoint-dir: file:///tmp/savepoints
env.log.dir: /opt/flink/log"""

DEFAULT, BACKGROUND = "#e6e6e6", "#2b2f36"
PALETTE = ["#2b2f36", "#e06c75", "#b5bd68", "#e5c07b", "#61afef", "#c678dd", "#56b6c2", "#e6e6e6"]


def run(*command, check=True):
    done = subprocess.run(command, capture_output=True, text=True)
    if check and done.returncode:
        raise RuntimeError(f"{' '.join(command[:5])}: {done.stderr.strip()[-600:]}")
    return done.stdout


def start(binary, folder):
    for node in NODES:
        role = node.split("-")[0]
        # Every node sees the same checkpoints.
        run("docker", "run", "-d", "--name", f"flinktop-demo-{node}", "--hostname", node,
            "--network", NETWORK, "--network-alias", node, "-v", f"{NETWORK}:/tmp/checkpoints",
            "--user", "0", "-e", f"FLINK_PROPERTIES={CONFIG}", FLINK, role)
    run("docker", "run", "-d", "--name", TERMINAL, "--network", NETWORK, "-e", "LANG=C.UTF-8",
        "-e", "TERM=xterm-256color", "debian:stable-slim", "sleep", "infinity")
    run("docker", "exec", TERMINAL, "sh", "-c", "apt-get update -q && apt-get install -qy tmux")
    run("docker", "cp", "-L", binary, f"{TERMINAL}:/usr/local/bin/flinktop")

    run("docker", "cp", "flinktop-demo-jobmanager:/opt/flink/lib", f"{folder}/lib")
    (folder / "Demo.java").write_text((ROOT / "tools/Demo.java").read_text())
    build = "flinktop-demo-build"
    run("docker", "create", "--name", build, "eclipse-temurin:17-jdk", "sh", "-c",
        "cd /work && javac -nowarn --release 17 -cp 'lib/*' -d classes Demo.java"
        " && jar cfe demo.jar Demo -C classes .")
    run("docker", "cp", str(folder), f"{build}:/work")
    run("docker", "start", "-a", build)
    run("docker", "cp", f"{build}:/work/demo.jar", str(folder))
    run("docker", "cp", f"{folder}/demo.jar", "flinktop-demo-jobmanager:/tmp/demo.jar")
    for job in JOBS:
        run("docker", "exec", "flinktop-demo-jobmanager", "flink", "run", "-d", "/tmp/demo.jar", job)
        time.sleep(1)


def remove():
    names = [f"flinktop-demo-{name}" for name in [*NODES, "build"]]
    run("docker", "rm", "-f", "-v", TERMINAL, *names, check=False)
    run("docker", "volume", "rm", NETWORK, check=False)
    run("docker", "network", "rm", NETWORK, check=False)


class Screen:
    """A flinktop in a tmux session of its own."""

    def __init__(self, name, rows, options):
        self.name = name
        self.rows = rows
        self.tmux("-u", "new-session", "-d", "-s", name, "-x", str(COLUMNS), "-y", str(rows),
                  " ".join(["flinktop", "--url", "http://jobmanager:8081", *options]))

    def tmux(self, *command):
        return run("docker", "exec", TERMINAL, "tmux", *command)

    def text(self, *options):
        return self.tmux("capture-pane", "-p", *options, "-t", self.name)

    def press(self, *keys):
        for key in keys:
            self.tmux("send-keys", "-t", self.name, key)
            time.sleep(0.3)

    def shows(self, pattern):
        """Waits until the screen shows it, and a little longer for the rest."""
        end = time.monotonic() + 40
        while not re.search(pattern, self.text(), re.M):
            if time.monotonic() > end:
                raise RuntimeError(f"{self.name}: no {pattern!r}\n{self.text()}")
            time.sleep(0.3)
        time.sleep(1.5)

    def select(self, name):
        """Moves down to the row that has the name. The selected row is reversed."""
        # The selection stays on its problem while others come in above it.
        self.press(*"kkkkkk")
        for _ in range(20):
            if any(name in line and re.search(r"\x1b\[(1;)?7m", line)
                   for line in self.text("-e").splitlines()[3:]):
                return
            self.press("j")
        raise RuntimeError(f"{self.name}: no row {name!r}\n{self.text()}")

    def open_job(self, name, section):
        self.select(name)
        self.press("Enter")
        self.shows("1 Vertices")
        self.press(section)
        time.sleep(2)


def color(code, fallback):
    if code is None:
        return fallback
    if code < 16:
        return PALETTE[code % 8]
    if code >= 232:
        return "#{0:02x}{0:02x}{0:02x}".format(8 + (code - 232) * 10)
    code -= 16
    levels = [0, 95, 135, 175, 215, 255]
    return "#{:02x}{:02x}{:02x}".format(
        levels[code // 36], levels[code // 6 % 6], levels[code % 6])


def to_html(screen):
    rows = []
    foreground = background = None
    is_bold = is_reversed = False
    for line in screen.splitlines():
        row = []
        for sequence, text in re.findall(r"\x1b\[([0-9;]*)m|([^\x1b])", line):
            if not text:
                codes = [int(code or 0) for code in sequence.split(";")]
                while codes:
                    code = codes.pop(0)
                    if code == 0:
                        foreground = background = None
                        is_bold = is_reversed = False
                    elif code in (1, 22):
                        is_bold = code == 1
                    elif code in (7, 27):
                        is_reversed = code == 7
                    elif code in (38, 48):
                        assert codes.pop(0) == 5, sequence
                        if code == 38:
                            foreground = codes.pop(0)
                        else:
                            background = codes.pop(0)
                    elif 30 <= code <= 37 or code == 39:
                        foreground = None if code == 39 else code - 30
                    elif 90 <= code <= 97:
                        foreground = code - 90
                    elif 40 <= code <= 47 or code == 49:
                        background = None if code == 49 else code - 40
                continue
            front, back = color(foreground, DEFAULT), color(background, BACKGROUND)
            if is_reversed:
                front, back = back, front
            kind = "wide" if unicodedata.east_asian_width(text) in "WF" else ""
            weight = ";font-weight:bold" if is_bold else ""
            row.append(f'<i class="{kind}" style="color:{front};background:{back}{weight}">'
                       f"{html.escape(text)}</i>")
        rows.append(f"<div>{''.join(row)}</div>")
    return f"""<!doctype html><meta charset="utf-8"><style>
body {{ margin: 0; background: {BACKGROUND}; padding: 42px 12px 12px;
  font: 14px/17px Menlo, "DejaVu Sans Mono", monospace; }}
div {{ height: 17px; white-space: pre; }}
i {{ display: inline-block; width: {CELL}px; height: 17px; font-style: normal;
  vertical-align: top; }}
i.wide {{ width: {2 * CELL}px; font: 16px/17px D2Coding, "Apple SD Gothic Neo", sans-serif; }}
b {{ position: absolute; top: 14px; width: 12px; height: 12px; border-radius: 6px; }}
</style><b style="left:14px;background:#ff5f57"></b><b style="left:34px;background:#febc2e"></b>
<b style="left:54px;background:#28c840"></b>{''.join(rows)}"""


def take(chrome, folder, screen, name):
    page = folder / f"{name}.html"
    page.write_text(to_html(screen.text("-e")))
    picture = ROOT / f"docs/img/{name}.png"
    width, height = round(COLUMNS * CELL) + 24, screen.rows * 17 + 54
    subprocess.run(
        [chrome, "--headless", "--disable-gpu", f"--user-data-dir={folder}/chrome",
         "--force-device-scale-factor=2", "--hide-scrollbars", f"--window-size={width},{height}",
         f"--screenshot={picture}", page.as_uri()],
        check=True, capture_output=True, timeout=60)
    print(picture.relative_to(ROOT), flush=True)


def jobs(screen):
    screen.select("Order Enrichment")


def analysis(screen):
    screen.press("Tab", "Tab")
    # Without "…", nothing is still being confirmed.
    screen.shows(r"Analysis ●\d+ *$")
    screen.select("Order Enrichment")


def investigation(screen):
    screen.press("Tab", "Tab")
    screen.select("#2")
    screen.press("a")
    screen.shows("Likely")


def graph(screen):
    screen.select("Returns Handling")
    screen.press("Enter")
    screen.shows("#2 Check condition")
    # To the vertex that both sinks read, once its load is known.
    screen.press("l")
    screen.shows(r"busy \d\d%")
    time.sleep(2)


def job_running(screen):
    screen.open_job("Order Enrichment", "1")
    screen.press("j", "]", "]", "]", "]")
    time.sleep(3)


def checkpoint(screen):
    screen.open_job("Order Enrichment", "2")
    screen.select("FAILED")
    screen.press("Enter")
    screen.shows("ACKED")


def exceptions(screen):
    screen.open_job("Stock Sync", "3")


def diagnosis(screen):
    screen.open_job("Order Enrichment", "4")


def cluster(screen):
    screen.press("Tab", "j")
    time.sleep(3)


def node_log(screen):
    screen.press("Tab", "Enter")
    screen.shows("rows")
    screen.press("/", "Could not write", "Enter")
    time.sleep(1)


def actions(screen):
    screen.open_job("Payment Fraud Detection", "1")
    screen.press("x")
    time.sleep(1)


def open_metrics(screen):
    screen.shows("Payment Fraud Detection")
    screen.open_job("Payment Fraud Detection", "1")
    screen.press("j", *"]" * 8, "m")
    screen.shows("fraud.flagged")


def metrics(screen):
    screen.shows(r"fraud\.flagged.*/s")


KOREAN = ["--lang", "ko"]
ENGLISH = ["--lang", "en"]
PICTURES = {
    "jobs": (jobs, 18, ENGLISH),
    "analysis": (analysis, 26, ENGLISH),
    "investigation": (investigation, 20, ENGLISH),
    "graph": (graph, 30, ENGLISH),
    "job-running": (job_running, 26, ENGLISH),
    "checkpoint": (checkpoint, 26, ENGLISH),
    "exceptions": (exceptions, 28, ENGLISH),
    "diagnosis": (diagnosis, 32, ENGLISH),
    "cluster": (cluster, 20, ENGLISH),
    "node-log": (node_log, 26, ENGLISH),
    "actions": (actions, 26, [*ENGLISH, "--allow-actions"]),
    "analysis.ko": (analysis, 26, KOREAN),
    "diagnosis.ko": (diagnosis, 32, KOREAN),
    "metrics": (metrics, 26, ENGLISH),
}


def take_all(chrome, folder):
    # tmux takes no dot in the name of a session.
    screens = {name: Screen(name.replace(".", "-"), rows, options)
               for name, (_, rows, options) in PICTURES.items()}
    # Its charts get a bar every 10 seconds from now on, so it comes last.
    open_metrics(screens["metrics"])
    # A bottleneck has to last 20 seconds before it is one.
    time.sleep(35)
    for name, (go_there, _, _) in PICTURES.items():
        go_there(screens[name])
        take(chrome, folder, screens[name], name)


def main():
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    binary, chrome = sys.argv[1:]
    with tempfile.TemporaryDirectory() as temporary:
        folder = Path(temporary)
        # Outside of try, so that a second run fails without removing the cluster of the first.
        run("docker", "network", "create", NETWORK)
        try:
            start(binary, folder)
            # Until checkpoints have failed and the database has gone away.
            time.sleep(60)
            take_all(chrome, folder)
        finally:
            remove()


if __name__ == "__main__":
    main()
