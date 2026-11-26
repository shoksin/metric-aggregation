"""Run one reproducible workload on its own PostgreSQL and Compose network."""

import argparse
import csv
import fcntl
import json
import os
import signal
import subprocess
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from statistics import median
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "results" / "experiments"
CASES = {
    f"{profile}-w{workers}-r{repeat}": (profile, workers, repeat)
    for repeat in (1, 2, 3)
    for workers in (1, 2, 4, 8)
    for profile in ("uniform", "hot")
}
IMAGE = "metricsd-loadtest:experiment"


def run(args, *, env=None, capture=False, check=True, timeout=180):
    return subprocess.run(args, cwd=ROOT, env=env, check=check, timeout=timeout,
                          text=True, stdout=subprocess.PIPE if capture else None)


def json_write(path, data):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n")
    temporary.replace(path)


def states(case):
    return sorted((RESULTS / case).glob("*/state.json"), key=lambda p: p.stat().st_mtime)


def update_matrix():
    temporary = RESULTS / f"matrix-{os.getpid()}.tmp"
    with temporary.open("w", newline="") as output:
        table = csv.writer(output)
        table.writerow(["case", "profile", "workers", "repeat", "status", "result"])
        for case, params in CASES.items():
            runs = [(path, json.loads(path.read_text())) for path in states(case)]
            result = next((row for row in reversed(runs) if row[1]["status"] == "valid"),
                          runs[-1] if runs else None)
            table.writerow([case, *params, result[1]["status"] if result else "pending",
                            result[0].parent.relative_to(RESULTS) if result else ""])
    temporary.replace(RESULTS / "matrix.csv")


def summary():
    columns = ["profile", "workers", "valid_repeats", "target_met_runs"]
    metrics = [
        ("confirmed_points_per_second", "confirmedSamplesPerSecond"),
        ("p95_ms", "p95"),
        ("unsuccessful_percent", "unsuccessfulPercent"),
    ]
    for name, _ in metrics:
        columns.extend(f"{name}_{suffix}" for suffix in ("median", "min", "max"))
    destination = RESULTS / "summary.csv"
    with destination.open("w", newline="") as output:
        table = csv.writer(output)
        table.writerow(columns)
        for profile in ("uniform", "hot"):
            for workers in (1, 2, 4, 8):
                measured = []
                met = 0
                for repeat in (1, 2, 3):
                    for path in reversed(states(f"{profile}-w{workers}-r{repeat}")):
                        state = json.loads(path.read_text())
                        if state["status"] != "valid":
                            continue
                        report = json.loads((path.parent / state["report"]).read_text())
                        values = report["measured"]
                        measured.append({**values, "p95": values["latencyMs"]["p95"]})
                        met += int(state.get("targetMet", False))
                        break
                row = [profile, workers, len(measured), met]
                for _, key in metrics:
                    values = [entry[key] for entry in measured if entry[key] is not None]
                    row.extend([median(values), min(values), max(values)] if values else ["", "", ""])
                table.writerow(row)
    print(destination.read_text(), end="")


def collect_docker_stats(stop, output, containers):
    with output.open("w") as stream:
        while not stop.is_set():
            stats = run(["docker", "stats", "--no-stream", "--format", "{{json .}}", *containers],
                        capture=True, check=False, timeout=12)
            stamp = datetime.now(timezone.utc).isoformat()
            for line in stats.stdout.splitlines():
                stream.write(json.dumps({"time": stamp, **json.loads(line)}) + "\n")
            stream.flush()
            stop.wait(10)


def power_conditions():
    power = Path("/sys/class/power_supply")
    governors = Path("/sys/devices/system/cpu").glob("cpu[0-9]*/cpufreq/scaling_governor")
    return {
        "powerSupplyOnline": {path.parent.name: path.read_text().strip() for path in power.glob("*/online")},
        "batteryStatus": {path.parent.name: path.read_text().strip() for path in power.glob("BAT*/status")},
        "cpuGovernors": sorted({path.read_text().strip() for path in governors}),
    }


def experiment(case, pilot):
    profile, workers, repeat = ("uniform", 1, 0) if pilot else CASES[case]
    suffix = uuid4().hex[:10]
    project = f"metricsd-exp-{suffix}"
    directory = RESULTS / case / suffix
    directory.mkdir(parents=True)
    state_file = directory / "state.json"
    env = dict(os.environ, POSTGRES_PASSWORD="metrics_experiment", POSTGRES_PORT="0",
               METRICSD_PORT="0", PROMETHEUS_PORT="0", GRAFANA_PORT="0", INGEST_WORKERS=str(workers),
               INGEST_QUEUE_SIZE="32", INGEST_MAX_REQUESTS="64", LOG_LEVEL="info")
    generator_cpus = env.get("EXPERIMENT_GENERATOR_CPUS", "4-5")
    compose = ["docker", "compose", "-p", project, "-f", "compose.yaml",
               "-f", "loadtest/compose.experiment.yaml", "--profile", "observability"]
    state = {"case": case, "project": project, "status": "running",
             "startedAt": datetime.now(timezone.utc).isoformat()}
    json_write(state_file, state)
    update_matrix()
    stop = threading.Event()
    sampler = None
    generator = f"{project}-generator"

    try:
        revision = run(["git", "rev-parse", "HEAD"], capture=True).stdout.strip()
        dirty = bool(run(["git", "status", "--porcelain"], capture=True).stdout.strip())
        run(["docker", "build", "-t", IMAGE, "loadtest"], timeout=600)
        run([*compose, "up", "--build", "-d", "--wait", "--wait-timeout", "90",
             "metricsd", "prometheus"], env=env, timeout=600)
        containers = [run([*compose, "ps", "-q", name], env=env, capture=True).stdout.strip()
                      for name in ("metricsd", "postgres", "prometheus")]
        inspect = run(["docker", "inspect", *containers], capture=True)
        json_write(directory / "stand.json", {
            "revision": revision, "dirtyWorktree": dirty,
            "cpu": json.loads(run(["lscpu", "-J"], capture=True).stdout),
            "memTotal": Path("/proc/meminfo").read_text().splitlines()[0],
            "power": power_conditions(),
            "dockerVersion": run(["docker", "version", "--format", "{{.Server.Version}}"], capture=True).stdout.strip(),
            "composeVersion": run(["docker", "compose", "version", "--short"], capture=True).stdout.strip(),
            "containers": [{
                "name": item["Name"], "image": item["Config"]["Image"], "imageId": item["Image"],
                "cpuSet": item["HostConfig"]["CpusetCpus"], "nanoCPUs": item["HostConfig"]["NanoCpus"],
                "memoryLimitBytes": item["HostConfig"]["Memory"],
            } for item in json.loads(inspect.stdout)],
            "generator": {"sameHost": True, "cpuSet": generator_cpus, "cpus": 2, "memory": "2g"},
            "app": {"workers": workers, "queue": 32, "admission": 64, "dbPool": 8},
            "repeat": repeat,
        })
        event_start = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(minutes=1)
        options = {
            "BASE_URL": "http://metricsd:8080", "PROMETHEUS_URL": "http://prometheus:9090",
            "LOAD_RESULTS_DIR": "/results", "LOAD_REVISION": revision + ("-dirty" if dirty else ""),
            "LOAD_DISTRIBUTION": profile, "LOAD_RATE": "5" if pilot else "50",
            "LOAD_BATCH_SIZE": "20" if pilot else "200", "LOAD_SERIES_COUNT": "8" if pilot else "1000",
            "LOAD_WARMUP_SECONDS": "2" if pilot else "60", "LOAD_DURATION_SECONDS": "4" if pilot else "600",
            "LOAD_SEED": "20261126", "LOAD_PREALLOCATED_VUS": "64", "LOAD_MAX_VUS": "128",
            "LOAD_EVENT_START": event_start.isoformat(),
        }
        start = ["docker", "run", "-d", "--name", generator, "--network", f"{project}_default",
                 "--user", f"{os.getuid()}:{os.getgid()}", "--cpus", "2", "--cpuset-cpus", generator_cpus,
                 "--memory", "2g", "-v", f"{directory}:/results"]
        for key, value in options.items():
            start.extend(["-e", f"{key}={value}"])
        run([*start, IMAGE])
        sampler = threading.Thread(target=collect_docker_stats, args=(
            stop, directory / "docker-stats.jsonl", [*containers, generator]), daemon=True)
        sampler.start()
        print(f"Running {case}. Results in {directory}", flush=True)
        wait = run(["docker", "wait", generator], capture=True, timeout=900)
        with (directory / "generator.log").open("w") as log:
            subprocess.run(["docker", "logs", generator], stdout=log, stderr=subprocess.STDOUT,
                           check=False, timeout=30)
        report_path = next(directory.glob("*/report.json"), None)
        if report_path is None:
            raise RuntimeError("generator did not produce report.json; see generator.log")
        report = json.loads(report_path.read_text())
        measured = report.get("measured", {})
        if wait.stdout.strip() != "0" or report["verdict"] != "passed":
            raise RuntimeError(report.get("error", "generator failed"))
        state["report"] = str(report_path.relative_to(directory))
        if measured["droppedIterations"]:
            raise RuntimeError(f'{measured["droppedIterations"]} k6 iterations were dropped during measurement')
        state["status"] = "valid"
        if not pilot:
            latency = measured["latencyMs"]["p95"]
            state["targetMet"] = (
                measured["confirmedSamplesPerSecond"] >= 10_000 and latency is not None and latency <= 100
                and measured["unsuccessfulPercent"] < 0.1
            )
        print(json.dumps(measured, ensure_ascii=False, indent=2))
    except (Exception, KeyboardInterrupt) as error:
        state["status"] = "invalid"
        state["error"] = str(error) or "interrupted"
        raise
    finally:
        stop.set()
        try:
            if sampler is not None:
                sampler.join(timeout=15)
            run(["docker", "rm", "-f", generator], check=False)
            run([*compose, "down", "--volumes"], env=env)
        finally:
            state["finishedAt"] = datetime.now(timezone.utc).isoformat()
            json_write(state_file, state)
            update_matrix()


def interrupted(_signal, _frame):
    raise KeyboardInterrupt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("case", choices=["next", "pilot", "list", "summary", *CASES], help="case to run")
    choice = parser.parse_args().case
    RESULTS.mkdir(parents=True, exist_ok=True)
    if choice == "summary":
        summary()
        return
    if choice == "list":
        if not (RESULTS / "matrix.csv").is_file():
            update_matrix()
        print((RESULTS / "matrix.csv").read_text(), end="")
        return
    with (RESULTS / ".lock").open("w") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            parser.exit(1, "Another experiment is running. Check the results directory.\n")
        if choice == "next":
            choice = next((case for case in CASES if not any(
                json.loads(path.read_text())["status"] == "valid" for path in states(case))), None)
            if choice is None:
                print("All comparison cases have a valid run.")
                return
        experiment(choice, choice == "pilot")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, interrupted)
    main()
