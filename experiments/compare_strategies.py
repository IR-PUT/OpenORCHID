"""Compares the built-in domain-selection strategies on the same generated workload.

    uv run python -m experiments.compare_strategies                    # full experiment (~15 min, parallel runs)
    uv run python -m experiments.compare_strategies --seeds 1 --max-candidates 6   # quick check
    uv run python -m experiments.compare_strategies --failure          # the same, ran-2 crashes at t = 30 s

Every run is an ordinary scenario (experiments/strategy_comparison.yaml + intents generated from a seed), executed
in its own process (the mocks replace aiokafka/nats per process). The orchestration code is not modified.

Workload (per seed): Poisson arrivals, bandwidth 20/40/60 MHz, duration 15-25 s, all in TA 1000;
a share of the intents is latency-sensitive (rfs_core.latency_ms = 5, i.e. only ran-1+core-a and ran-2+core-b qualify).

With --failure, ran-2 crashes at t = 30 s (no heartbeats, no answers): the registry declares it lost after
3 missed heartbeats (10 s interval), its services are ended, and until then feasibility requests to it time out.

Output (experiments/results/, with --failure experiments/results/failure/): runs/<run>.json (full report of every run), runs.csv (one row per run),
summary.csv and summary.tex (mean and standard deviation over the seeds).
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
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

HERE = Path(__file__).parent
TOPOLOGY = HERE / "strategy_comparison.yaml"
RESULTS = HERE / "results"

STRATEGIES = ["first_available", "least_loaded", "lowest_latency", "random"]
CAPACITY_MHZ = {"ran-1": 100, "ran-2": 200, "ran-3": 300}
FAILURE = {"at_s": 30.0, "domain": "ran-2", "action": "crash"}
LINK_LATENCY_MS = {("ran-1", "core-a"): 2, ("ran-1", "core-b"): 8, ("ran-2", "core-a"): 6,
                   ("ran-2", "core-b"): 4, ("ran-3", "core-a"): 9, ("ran-3", "core-b"): 12}


def generate_workload(seed: int, n_intents: int, arrival_rate: float, strict_share: float) -> list[dict]:
    rng = random.Random(seed)
    t, intents = 0.0, []
    for _ in range(n_intents):
        strict = rng.random() < strict_share
        core = {"priority": rng.choice([1, 2, 3])}
        if strict:
            core["latency_ms"] = 5
        intents.append({
            "at_s": round(t, 2),
            "rfs": {"ran": {"bandwidth_mhz": rng.choice([20, 40, 60]), "tac": 1000,
                            "duration_s": round(rng.uniform(15, 25), 1)},
                    "core": core},
        })
        t += rng.expovariate(arrival_rate)
    return intents


def run_one(args) -> int:
    """Worker: runs a single scenario in this process and writes its report."""
    from loguru import logger as log

    from idmo_system.runner import ScenarioRunner
    from idmo_system.scenario import Scenario

    log.remove()
    log.add(sys.stderr, level="ERROR")
    scenario = Scenario.from_yaml(TOPOLOGY)
    data = scenario.model_dump(by_alias=True)
    data["name"] = f"{args.strategy}_c{args.max_candidates}_s{args.seed}"
    data["orchestrator"].update(domain_selection=args.strategy, max_candidates=args.max_candidates, seed=args.seed)
    data["runtime"].update(gateway_port=args.port, seed=args.seed)
    data["intents"] = generate_workload(args.seed, args.intents, args.arrival_rate, args.strict_share)
    data["events"] = [FAILURE] if args.failure else []
    scenario = Scenario.model_validate(data)

    result = asyncio.run(ScenarioRunner(scenario).run())
    Path(args.out).write_text(json.dumps(result.to_dict(), indent=2), encoding="utf-8")
    return 0


def metrics(report: dict) -> dict:
    intents = report["intents"]
    crash_t = next((e["t_s"] for e in report["events"] if e["action"] == "crash"), None)
    crashed = next((e["domain"] for e in report["events"] if e["action"] == "crash"), None)
    # Accepted = the service became ACTIVE (domains selected and provisioned)
    accepted = [i for i in intents if any(h.get("lifecycle_status") == "ACTIVE" for h in i["history"])]
    strict = [i for i in intents if "latency_ms" in i["request"]["rfs"]["core"]]
    tolerant = [i for i in intents if i not in strict]

    def acc(group):
        return sum(i in accepted for i in group) / len(group) if group else float("nan")

    def requested(i): # MHz*s
        return i["request"]["rfs"]["ran"]["bandwidth_mhz"] * i["request"]["rfs"]["ran"]["duration_s"]

    def active_since(i):
        return next((h["t_s"] for h in i["history"] if h.get("lifecycle_status") == "ACTIVE"), None)

    def hit(i): # Service running on the crashed domain at the moment of the crash
        start = active_since(i)
        return (crashed is not None and start is not None and crashed in i["selected_domains"].values()
                and start < crash_t < start + i["request"]["rfs"]["ran"]["duration_s"])

    def active_s(i): # How long the service actually ran (until expiry, SLA termination, or the crash of its domain)
        start = active_since(i)
        end = next((h["t_s"] for h in i["history"] if h.get("current_handling_state") == "HANDLING_ENDED"), None)
        if start is None or end is None:
            return 0.0
        return (crash_t if hit(i) else end) - start

    def setup_s(i):
        active = active_since(i)
        return None if active is None else active - i["submitted_at_s"]

    carried = {ran: sum(i["request"]["rfs"]["ran"]["bandwidth_mhz"] * active_s(i)
                        for i in accepted if i["selected_domains"]["ran"] == ran) for ran in CAPACITY_MHZ}
    setups = [s for s in map(setup_s, accepted) if s is not None]
    interrupted = [i for i in accepted if hit(i)]
    lost_reports = [i for i in interrupted if "lost heartbeat" in i["last_message"]]
    return {
        "intents": len(intents),
        "not_terminal": sum(i["final_state"] not in ("HANDLING_ENDED", "REJECTED") for i in intents),
        "acceptance": acc(intents),
        "acceptance_strict": acc(strict),
        "acceptance_tolerant": acc(tolerant),
        "carried_share": sum(carried.values()) / sum(map(requested, intents)), # MHz*s actually served / requested
        "attempts": statistics.mean(len(i["attempts"]) for i in intents),
        "failed_attempts": statistics.mean(len(i["attempts"]) - (i in accepted) for i in intents),
        "setup_s": statistics.mean(setups) if setups else float("nan"),
        "link_latency_ms": statistics.mean(LINK_LATENCY_MS[(i["selected_domains"]["ran"], i["selected_domains"]["core"])]
                                           for i in accepted) if accepted else float("nan"),
        **{f"share_{ran}": carried[ran] / max(sum(carried.values()), 1) for ran in CAPACITY_MHZ},
        # Services ended by the loss of their domain, and the service time they lost (requested minus served)
        "interrupted": len(interrupted) / len(accepted) if accepted else 0.0,
        "lost_service_s": statistics.mean(i["request"]["rfs"]["ran"]["duration_s"] - active_s(i) for i in interrupted)
                          if interrupted else 0.0,
        # Time from the crash until IDMO reported the interruption to the user (domain-loss detection)
        "detection_s": statistics.mean(next(h["t_s"] for h in i["history"] if "lost heartbeat" in h.get("message", ""))
                                       - crash_t for i in lost_reports) if lost_reports else 0.0,
    }


COLUMNS = [("acceptance", "Accepted [\\%]", 100), ("acceptance_strict", "Accepted, 5\\,ms [\\%]", 100),
           ("acceptance_tolerant", "Accepted, other [\\%]", 100), ("carried_share", "Carried MHz$\\cdot$s [\\%]", 100),
           ("failed_attempts", "Rejected tries / intent", 1), ("link_latency_ms", "Link latency [ms]", 1),
           ("setup_s", "Setup time [s]", 1), ("share_ran-1", "ran-1", 100), ("share_ran-2", "ran-2", 100),
           ("share_ran-3", "ran-3", 100), ("interrupted", "Interrupted [\\%]", 100),
           ("lost_service_s", "Lost service time [s]", 1), ("detection_s", "Detection delay [s]", 1)]
TABLE_COLUMNS = COLUMNS[:6] # In the LaTeX table; the RAN shares are one combined column, setup time is in the CSV only


def summarize(rows: list[dict]) -> list[dict]:
    summary = []
    for max_c in sorted({r["max_candidates"] for r in rows}):
        for strategy in STRATEGIES:
            group = [r for r in rows if r["strategy"] == strategy and r["max_candidates"] == max_c]
            if not group:
                continue
            entry = {"strategy": strategy, "max_candidates": max_c, "runs": len(group)}
            for key, _, _ in COLUMNS:
                values = [r[key] for r in group]
                entry[key] = statistics.mean(values)
                entry[key + "_std"] = statistics.stdev(values) if len(values) > 1 else 0.0
            summary.append(entry)
    return summary


def write_latex(summary: list[dict], path: Path):
    lines = ["% Generated by experiments/compare_strategies.py - mean (standard deviation) over the workload seeds",
             "\\begin{tabular}{ll" + "r" * (len(TABLE_COLUMNS) + 1) + "}", "\\hline",
             "Cand. & Strategy & " + " & ".join(h for _, h, _ in TABLE_COLUMNS) + " & Share ran-1/2/3 [\\%] \\\\",
             "\\hline"]
    for e in summary:
        cells = []
        for key, _, scale in TABLE_COLUMNS:
            digits = 0 if scale == 100 else (2 if key == "failed_attempts" else 1)
            cells.append(f"{e[key] * scale:.{digits}f} ({e[key + '_std'] * scale:.{digits}f})")
        cells.append("/".join(f"{100 * e['share_' + ran]:.0f}" for ran in CAPACITY_MHZ))
        strategy = e["strategy"].replace("_", "\\_")
        lines.append(f"{e['max_candidates']} & \\texttt{{{strategy}}} & " + " & ".join(cells) + " \\\\")
    lines += ["\\hline", "\\end{tabular}"]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def write_csv(rows: list[dict], path: Path):
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--seeds", type=int, default=10, help="Number of workload seeds (1..N)")
    parser.add_argument("--max-candidates", type=int, nargs="+", default=[1, 6])
    parser.add_argument("--strategies", nargs="+", default=STRATEGIES, choices=STRATEGIES)
    parser.add_argument("--intents", type=int, default=50)
    parser.add_argument("--arrival-rate", type=float, default=0.75, help="Intents per second")
    parser.add_argument("--strict-share", type=float, default=0.3, help="Share of intents requiring 5 ms core latency")
    parser.add_argument("--parallel", type=int, default=8, help="Runs executed at the same time")
    parser.add_argument("--failure", action="store_true", help="ran-2 crashes at t = 30 s")
    parser.add_argument("--aggregate-only", action="store_true", help="Only recompute the tables from runs/*.json")
    # Worker mode (used internally)
    parser.add_argument("--one", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--strategy", help=argparse.SUPPRESS)
    parser.add_argument("--seed", type=int, help=argparse.SUPPRESS)
    parser.add_argument("--port", type=int, help=argparse.SUPPRESS)
    parser.add_argument("--out", help=argparse.SUPPRESS)
    args = parser.parse_args()

    if args.one:
        args.max_candidates = args.max_candidates[0]
        return run_one(args)

    results = RESULTS / "failure" if args.failure else RESULTS
    runs_dir = results / "runs"
    runs_dir.mkdir(parents=True, exist_ok=True)
    if not args.aggregate_only:
        jobs = [(s, c, seed) for c in args.max_candidates for s in args.strategies for seed in range(1, args.seeds + 1)]
        started = time.monotonic()

        def launch(job_index_and_job):
            index, (strategy, max_c, seed) = job_index_and_job
            out = runs_dir / f"{strategy}_c{max_c}_s{seed}.json"
            if out.exists(): # Already done (e.g. the experiment is extended with more seeds); delete to re-run
                return
            cmd = [sys.executable, "-m", "experiments.compare_strategies", "--one", "--strategy", strategy,
                   "--max-candidates", str(max_c), "--seed", str(seed), "--port", str(18000 + index),
                   "--out", str(out), "--intents", str(args.intents), "--arrival-rate", str(args.arrival_rate),
                   "--strict-share", str(args.strict_share)] + (["--failure"] if args.failure else [])
            proc = subprocess.run(cmd, capture_output=True, text=True)
            status = "ok" if proc.returncode == 0 else f"FAILED ({proc.returncode})\n{proc.stderr[-2000:]}"
            print(f"[{time.monotonic() - started:6.0f}s] {out.stem}: {status}", flush=True)

        with ThreadPoolExecutor(max_workers=args.parallel) as pool:
            list(pool.map(launch, enumerate(jobs)))

    rows = []
    for path in sorted(runs_dir.glob("*.json")):
        strategy, max_c, seed = path.stem.rsplit("_", 2)
        rows.append({"strategy": strategy, "max_candidates": int(max_c[1:]), "seed": int(seed[1:]),
                     **metrics(json.loads(path.read_text(encoding="utf-8")))})
    if not rows:
        print("No runs found.")
        return 1
    write_csv(rows, results / "runs.csv")
    summary = summarize(rows)
    write_csv(summary, results / "summary.csv")
    write_latex(summary, results / "summary.tex")

    incomplete = [r for r in rows if r["not_terminal"]]
    if incomplete:
        print(f"WARNING: {len(incomplete)} runs have intents without a terminal state (raise runtime.duration_s).")
    print(f"\n{'cand':>4} {'strategy':<16} {'acc%':>5} {'acc5ms%':>7} {'accOth%':>7} {'carried%':>8} "
          f"{'rej.tries':>9} {'setup_s':>7} {'lat_ms':>6}  ran-1/2/3 %")
    for e in summary:
        print(f"{e['max_candidates']:>4} {e['strategy']:<16} {100 * e['acceptance']:5.1f} {100 * e['acceptance_strict']:7.1f} "
              f"{100 * e['acceptance_tolerant']:7.1f} {100 * e['carried_share']:8.1f} {e['failed_attempts']:9.2f} "
              f"{e['setup_s']:7.2f} {e['link_latency_ms']:6.1f}  "
              f"{100 * e['share_ran-1']:.0f}/{100 * e['share_ran-2']:.0f}/{100 * e['share_ran-3']:.0f}"
              + (f"  interrupted {100 * e['interrupted']:.0f}%, lost {e['lost_service_s']:.1f}s" if e["interrupted"] else ""))
    print(f"\nTables: {results / 'summary.csv'}, {results / 'summary.tex'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
