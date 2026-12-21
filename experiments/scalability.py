"""Scalability: orchestration latency, acceptance, message rates and CPU load under growing workloads.

    uv run python -m experiments.scalability                 # mock Kafka/NATS: arrival-rate and domain-count sweeps
    uv run python -m experiments.scalability --real          # the same on the docker-compose Kafka + NATS (smaller sweep)

Each point is one scenario run in its own process (one after another, so CPU measurements do not interfere):
n RAN domains (4000 MHz each, so capacity is not the limit) and 2 COREs, `least_loaded` selection, intents arriving
as a Poisson process for 40 s (20-60 MHz, 15-25 s), telemetry every 5 s, heartbeats every 10 s.
Measured: acceptance, setup latency (submission -> ACTIVE: translation-free path through gateway, saga, feasibility,
topic creation, provisioning), peak number of concurrently active services, NATS/Kafka message rates (from the
scenario logs) and the CPU time of the process (the whole IDMO plus the simulated domains and, with mocks, the buses).

Output: experiments/results/scalability[_real]/points.csv and runs/<point>.json.
"""

import argparse
import asyncio
import csv
import json
import random
import statistics
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).parent
ARRIVAL_WINDOW_S = 40.0

SWEEPS = {
    "mock": [("rate", r, 6) for r in (0.5, 1, 2, 4, 8, 16)] + [("domains", 4, n) for n in (3, 12, 24, 48)],
    "real": [("rate", r, 6) for r in (0.5, 1, 2, 4)],
}


def build_scenario(rate: float, n_ran: int, seed: int, real: bool, output_dir: str) -> dict:
    rng = random.Random(seed)
    cores = [{"name": f"core-{c}", "type": "core",
              "capabilities": {"cpu": 64, "memory_gb": 256, "storage_gb": 2000, "maxNumberofUEs": 1_000_000}}
             for c in "ab"]
    rans = [{"name": f"ran-{i + 1}", "type": "ran",
             "capabilities": {"maxNumberofUEs": 100_000, "nROperatingBands": ["n78"],
                              "coverageAreaTAList": [[260, 6, 1000]], "positioning": True,
                              "core_links": {c["name"]: round(rng.uniform(2, 12), 1) for c in cores}},
             "behavior": {"max_bandwidth_mhz": 4000}}
            for i in range(n_ran)]
    t, intents = 0.0, []
    while t < ARRIVAL_WINDOW_S:
        intents.append({"at_s": round(t, 3),
                        "rfs": {"ran": {"bandwidth_mhz": rng.choice([20, 40, 60]), "tac": 1000,
                                        "duration_s": round(rng.uniform(15, 25), 1)},
                                "core": {"priority": rng.choice([1, 2, 3])}}})
        t += rng.expovariate(rate)
    return {
        "name": f"rate{rate:g}_ran{n_ran}",
        "runtime": {"duration_s": ARRIVAL_WINDOW_S + 90, "output_dir": output_dir, "seed": seed,
                    "kafka": "real" if real else "mock", "nats": "real" if real else "mock",
                    "registration_timeout_s": 60},
        "orchestrator": {"domain_selection": "least_loaded", "max_candidates": 3, "seed": seed},
        "domains": cores + rans,
        "intents": intents,
    }


def run_one(args) -> int:
    """Worker: one scenario in this process; writes the report plus CPU time."""
    from loguru import logger as log

    from idmo_system.runner import ScenarioRunner
    from idmo_system.scenario import Scenario

    log.remove()
    log.add(sys.stderr, level="ERROR")
    scenario = Scenario.model_validate(build_scenario(args.rate, args.n_ran, args.seed, args.real, args.logs))
    cpu0, wall0 = time.process_time(), time.monotonic()
    result = asyncio.run(ScenarioRunner(scenario).run())
    report = result.to_dict()
    report["cpu_s"] = time.process_time() - cpu0
    report["wall_s"] = time.monotonic() - wall0
    Path(args.out).write_text(json.dumps(report, indent=2), encoding="utf-8")
    return 0


def percentile(values: list[float], q: float) -> float:
    if not values:
        return float("nan")
    values = sorted(values)
    k = (len(values) - 1) * q
    lo, hi = int(k), min(int(k) + 1, len(values) - 1)
    return values[lo] + (values[hi] - values[lo]) * (k - lo)


def metrics(report: dict, log_dir: Path) -> dict:
    intents = report["intents"]
    setups, spans = [], []
    for i in intents:
        active = next((h["t_s"] for h in i["history"] if h.get("lifecycle_status") == "ACTIVE"), None)
        end = next((h["t_s"] for h in i["history"] if h.get("current_handling_state") == "HANDLING_ENDED"), None)
        if active is not None:
            setups.append(active - i["submitted_at_s"])
            spans.append((active, end if end is not None else float("inf")))
    events = sorted([(a, 1) for a, _ in spans] + [(e, -1) for _, e in spans])
    peak = current = 0
    for _, delta in events:
        current += delta
        peak = max(peak, current)
    # Message counts: one line per message in the scenario logs; the rate is over the active part of the run
    duration = max((e for _, e in spans if e != float("inf")), default=report["wall_s"])
    nats_msgs = sum(1 for _ in open(log_dir / "nats.log", encoding="utf-8", errors="replace"))
    kafka_msgs = sum(1 for _ in open(log_dir / "kafka.log", encoding="utf-8", errors="replace"))
    return {
        "intents": len(intents),
        "acceptance": len(setups) / len(intents),
        "setup_p50_s": percentile(setups, 0.5),
        "setup_p95_s": percentile(setups, 0.95),
        "setup_max_s": max(setups, default=float("nan")),
        "peak_active": peak,
        "nats_msg_per_s": nats_msgs / duration,
        "kafka_msg_per_s": kafka_msgs / duration,
        "cpu_s": report["cpu_s"],
        "cpu_share": report["cpu_s"] / report["wall_s"], # 1.0 = one core fully busy
        "wall_s": report["wall_s"],
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--real", action="store_true", help="Real Kafka + NATS (docker compose up -d broker nats)")
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--aggregate-only", action="store_true")
    # Worker mode (used internally)
    parser.add_argument("--one", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--rate", type=float, help=argparse.SUPPRESS)
    parser.add_argument("--n-ran", type=int, help=argparse.SUPPRESS)
    parser.add_argument("--logs", help=argparse.SUPPRESS)
    parser.add_argument("--out", help=argparse.SUPPRESS)
    args = parser.parse_args()

    if args.one:
        return run_one(args)

    results = HERE / "results" / ("scalability_real" if args.real else "scalability")
    (results / "runs").mkdir(parents=True, exist_ok=True)
    points = SWEEPS["real" if args.real else "mock"]
    started = time.monotonic()
    rows = []
    for sweep, rate, n_ran in points:
        name = f"rate{rate:g}_ran{n_ran}"
        out = results / "runs" / f"{name}.json"
        log_root = results / "logs"
        if not args.aggregate_only and not out.exists():
            cmd = [sys.executable, "-m", "experiments.scalability", "--one", "--rate", str(rate), "--n-ran", str(n_ran),
                   "--seed", str(args.seed), "--logs", str(log_root), "--out", str(out)] + (["--real"] if args.real else [])
            proc = subprocess.run(cmd, capture_output=True, text=True)
            status = "ok" if proc.returncode == 0 else f"FAILED ({proc.returncode})\n{proc.stderr[-2000:]}"
            print(f"[{time.monotonic() - started:6.0f}s] {name}: {status}", flush=True)
        if out.exists():
            rows.append({"sweep": sweep, "rate": rate, "n_ran": n_ran,
                         # The runner names the log directory after the scenario, with "." replaced by "_"
                         **metrics(json.loads(out.read_text(encoding="utf-8")), log_root / name.replace(".", "_"))})

    if not rows:
        return 1
    with open(results / "points.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    print(f"\n{'sweep':<8} {'rate':>5} {'RANs':>4} {'n':>4} {'acc%':>5} {'p50 s':>6} {'p95 s':>6} {'max s':>6} "
          f"{'peak':>5} {'NATS/s':>7} {'Kafka/s':>7} {'CPU%':>5}")
    for r in rows:
        print(f"{r['sweep']:<8} {r['rate']:>5g} {r['n_ran']:>4} {r['intents']:>4} {100 * r['acceptance']:5.1f} "
              f"{r['setup_p50_s']:6.2f} {r['setup_p95_s']:6.2f} {r['setup_max_s']:6.2f} {r['peak_active']:>5} "
              f"{r['nats_msg_per_s']:7.1f} {r['kafka_msg_per_s']:7.1f} {100 * r['cpu_share']:5.1f}")
    print(f"\nTable: {results / 'points.csv'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
