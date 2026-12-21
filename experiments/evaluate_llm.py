"""Repeated LLM translation evaluation (the same test set as `python -m idmo_system evaluate-llm`).

    uv run python -m experiments.evaluate_llm [--repeats 3] [--models qwen2.5-coder:1.5b llama3.2:3b] [--regex]

Needs Ollama (docker compose up -d ollama ollama-model-puller; other models: ollama pull <name>). Uses the test set
of `evaluate-llm` (idmo_system/gateway/translator_eval.py). Reports, per model, field-level accuracy separately for
the two few-shot examples of the prompt (seen by the model) and the other sentences, exact translations (all fields
right, nothing invented), valid RFS answers, translation latency, errors per RFS field, and every wrong value with
how often it occurred. --regex adds the deterministic baseline of experiments/regex_baseline.py.
Output: experiments/results/llm_eval.json.
"""

import argparse
import asyncio
import json
import statistics
import sys
import time
from collections import Counter
from pathlib import Path

from loguru import logger as log

from idmo_system.gateway.translator import IntentTranslator
from idmo_system.gateway.translator_eval import CASES, compare

RESULTS = Path(__file__).parent / "results"


async def run(translator: IntentTranslator, repeats: int) -> dict:
    runs, errors, per_field = [], Counter(), Counter()
    await translator.translate_to_rfs(CASES[0].expression) # Warm-up: loads the model into memory
    for repeat in range(repeats):
        cases = []
        for case in CASES:
            start = time.monotonic()
            actual = await translator.translate_to_rfs(case.expression)
            elapsed = time.monotonic() - start
            correct, total, problems = compare(case.expected, actual)
            if actual is None:
                problems = ["translation failed"]
            errors.update(f"{case.label}: {p}" for p in problems)
            per_field.update(p.split(":")[0] for p in problems if p != "translation failed")
            cases.append({"label": case.label, "seen": case.label.startswith("prompt example"), "correct": correct,
                          "total": total, "exact": not problems, "latency_s": elapsed, "problems": problems,
                          "valid": actual is not None, "output": actual})
        runs.append(cases)
        fields = sum(c["correct"] for c in cases), sum(c["total"] for c in cases)
        print(f"run {repeat + 1}: fields {fields[0]}/{fields[1]}, exact {sum(c['exact'] for c in cases)}/{len(cases)}",
              flush=True)
    return {"runs": runs, "errors": errors, "per_field": per_field}


def report(result: dict, model: str) -> dict:
    runs = result["runs"]

    def share(subset):
        values = [sum(c["correct"] for c in r if subset(c)) / sum(c["total"] for c in r if subset(c)) for r in runs]
        return statistics.mean(values), (statistics.stdev(values) if len(values) > 1 else 0.0)

    latencies = [c["latency_s"] for r in runs for c in r]
    summary = {
        "model": model,
        "repeats": len(runs),
        "sentences": len(runs[0]),
        "fields_total": sum(c["total"] for c in runs[0]),
        "fields_new": sum(c["total"] for c in runs[0] if not c["seen"]),
        "accuracy_all": share(lambda c: True),
        "accuracy_new": share(lambda c: not c["seen"]),
        "accuracy_seen": share(lambda c: c["seen"]),
        "exact_per_run": [sum(c["exact"] for c in r) for r in runs],
        "exact_new_per_run": [sum(c["exact"] for c in r if not c["seen"]) for r in runs],
        "valid_per_run": [sum(c["valid"] for c in r) for r in runs],
        "errors_per_field": dict(result["per_field"].most_common()),
        "latency_s_mean": statistics.mean(latencies),
        "latency_s_median": statistics.median(latencies),
        "latency_s_max": max(latencies),
        "errors": dict(result["errors"].most_common()),
    }
    print(f"\nModel {model}, {summary['repeats']} runs of {summary['sentences']} sentences "
          f"({summary['fields_total']} fields, {summary['fields_new']} in the new sentences)")
    for key in ("accuracy_all", "accuracy_new", "accuracy_seen"):
        mean, std = summary[key]
        print(f"  {key:<14} {100 * mean:5.1f}% (std {100 * std:.1f})")
    print(f"  exact matches per run: {summary['exact_per_run']} (new sentences: {summary['exact_new_per_run']}), "
          f"valid RFS: {summary['valid_per_run']}")
    print(f"  errors per field (all runs): {summary['errors_per_field']}")
    print(f"  latency: mean {summary['latency_s_mean']:.2f}s, median {summary['latency_s_median']:.2f}s, "
          f"max {summary['latency_s_max']:.2f}s")
    print("  errors (occurrences over all runs):")
    for error, count in summary["errors"].items():
        print(f"    {count}x {error}")
    return summary


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--llm-address", default="http://127.0.0.1:11434/api/generate")
    parser.add_argument("--models", nargs="*", default=["qwen2.5-coder:1.5b"])
    parser.add_argument("--regex", action="store_true", help="Also evaluate the regular-expression baseline")
    args = parser.parse_args()

    log.remove()
    log.add(sys.stderr, level="ERROR")
    translators = {m: IntentTranslator(llm_address=args.llm_address, model=m) for m in args.models}
    if args.regex:
        from experiments.regex_baseline import RegexTranslator
        translators["regex-baseline"] = RegexTranslator()

    RESULTS.mkdir(parents=True, exist_ok=True)
    out = RESULTS / "llm_eval.json"
    previous = json.loads(out.read_text(encoding="utf-8")) if out.exists() else {}
    for name, translator in translators.items():
        print(f"\n=== {name} ===", flush=True)
        repeats = 1 if name == "regex-baseline" else args.repeats
        result = asyncio.run(run(translator, repeats))
        previous[name] = {"summary": report(result, name), "runs": result["runs"]}
        out.write_text(json.dumps(previous, indent=2), encoding="utf-8") # After every model - runs take long
    print(f"\nDetails: {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
