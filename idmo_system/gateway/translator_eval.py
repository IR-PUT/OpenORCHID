"""Measures how well the LLM translates natural-language intents into RFS: field-level accuracy and latency.

    python -m idmo_system evaluate-llm [--llm-address URL] [--model NAME]

The cases include the two few-shot examples from the prompt (the model has seen them) and new phrasings.
"""

import time
from dataclasses import dataclass

from idmo_system.gateway.translator import IntentTranslator


@dataclass
class TranslationCase:
    label: str
    expression: str
    expected: dict # {"ran": {...}, "core": {...}} - only the fields that must be extracted, everything else null


CASES = [
    TranslationCase(
        "prompt example 1",
        "We need a RAN with 100MHz bandwidth and 10ms latency. The core network should have 15ms latency and priority 1.",
        {"ran": {"bandwidth_mhz": 100, "latency_ms": 10}, "core": {"latency_ms": 15, "priority": 1}}),
    TranslationCase(
        "prompt example 2",
        "Set up a slice for 20 seconds with core priority 2 and 50ms latency. RAN bandwidth must be 20 MHz in TA 1000.",
        {"ran": {"bandwidth_mhz": 20, "tac": 1000, "duration_s": 20}, "core": {"latency_ms": 50, "priority": 2}}),
    TranslationCase(
        "ran only",
        "Low-latency slice for robots in TA 1000 for 20 seconds, 100 MHz, latency under 10 ms.",
        {"ran": {"bandwidth_mhz": 100, "latency_ms": 10, "tac": 1000, "duration_s": 20}, "core": {}}),
    TranslationCase(
        "throughput and UEs",
        "Provide 300 Mbps throughput for 150 devices in tracking area 2000 for 30 seconds.",
        {"ran": {"throughput_mbps": 300, "num_ues": 150, "tac": 2000, "duration_s": 30}, "core": {}}),
    TranslationCase(
        "duration in minutes",
        "Create a slice with 40 MHz of bandwidth that lasts 2 minutes, core priority 3.",
        {"ran": {"bandwidth_mhz": 40, "duration_s": 120}, "core": {"priority": 3}}),
    TranslationCase(
        "core only",
        "The core network must keep latency below 8 ms with the highest priority 1.",
        {"ran": {}, "core": {"latency_ms": 8, "priority": 1}}),
    TranslationCase(
        "all fields",
        "Stadium event in TA 4000: 200 MHz, 500 users, at least 150 Mbps and 20 ms radio latency for 45 seconds; "
        "core priority 1 with 15 ms latency.",
        {"ran": {"bandwidth_mhz": 200, "num_ues": 500, "throughput_mbps": 150, "latency_ms": 20, "tac": 4000,
                 "duration_s": 45}, "core": {"priority": 1, "latency_ms": 15}}),
    TranslationCase(
        "informal",
        "need a quick slice, 60 megahertz, area 3000, 10 ms ran latency, keep it for half a minute",
        {"ran": {"bandwidth_mhz": 60, "tac": 3000, "latency_ms": 10, "duration_s": 30}, "core": {}}),
    # --- Extended set: other units, word order, distracting numbers, longer and shorter requests ---
    TranslationCase(
        "gbps throughput",
        "Video backhaul with 1.5 Gbps throughput in TA 1000 for 5 minutes.",
        {"ran": {"throughput_mbps": 1500, "tac": 1000, "duration_s": 300}, "core": {}}),
    TranslationCase(
        "duration in hours",
        "Reserve 80 MHz for one hour for 2000 users.",
        {"ran": {"bandwidth_mhz": 80, "duration_s": 3600, "num_ues": 2000}, "core": {}}),
    TranslationCase(
        "seconds spelled out",
        "Ninety seconds of 20 MHz bandwidth in tracking area 1000, please.",
        {"ran": {"bandwidth_mhz": 20, "tac": 1000, "duration_s": 90}, "core": {}}),
    TranslationCase(
        "core first",
        "Core priority 2, core latency 12 ms; on the radio side 50 MHz and 25 ms latency.",
        {"ran": {"bandwidth_mhz": 50, "latency_ms": 25}, "core": {"priority": 2, "latency_ms": 12}}),
    TranslationCase(
        "factory",
        "Our factory in TA 5000 has 300 robots that need 5 ms radio latency and 40 MHz for 10 minutes.",
        {"ran": {"num_ues": 300, "latency_ms": 5, "bandwidth_mhz": 40, "tac": 5000, "duration_s": 600}, "core": {}}),
    TranslationCase(
        "distracting numbers",
        "For our 3 halls on floor 2 we need 100 MHz in tracking area 1000 for 60 seconds.",
        {"ran": {"bandwidth_mhz": 100, "tac": 1000, "duration_s": 60}, "core": {}}),
    TranslationCase(
        "priority words",
        "Emergency services slice with the highest core priority and core latency below 5 ms, 30 MHz.",
        {"ran": {"bandwidth_mhz": 30}, "core": {"priority": 1, "latency_ms": 5}}),
    TranslationCase(
        "throughput only",
        "I need at least 250 Mbps.",
        {"ran": {"throughput_mbps": 250}, "core": {}}),
    TranslationCase(
        "bandwidth only",
        "Give me 10 MHz.",
        {"ran": {"bandwidth_mhz": 10}, "core": {}}),
    TranslationCase(
        "ues only",
        "A slice for 750 connected devices.",
        {"ran": {"num_ues": 750}, "core": {}}),
    TranslationCase(
        "concert",
        "Concert in TA 2000 tonight: 1000 phones, 400 Mbps total, 100 MHz, 30 ms latency, for 3 minutes; "
        "core priority 2.",
        {"ran": {"tac": 2000, "num_ues": 1000, "throughput_mbps": 400, "bandwidth_mhz": 100, "latency_ms": 30,
                 "duration_s": 180}, "core": {"priority": 2}}),
    TranslationCase(
        "telemedicine",
        "Remote surgery link: radio latency 2 ms, core latency 3 ms, priority 1, 50 Mbps, 20 minutes.",
        {"ran": {"latency_ms": 2, "throughput_mbps": 50, "duration_s": 1200}, "core": {"latency_ms": 3, "priority": 1}}),
    TranslationCase(
        "abbreviations",
        "BW 40MHz, lat 15ms, TAC 3000, dur 45s.",
        {"ran": {"bandwidth_mhz": 40, "latency_ms": 15, "tac": 3000, "duration_s": 45}, "core": {}}),
    TranslationCase(
        "core priority 3",
        "Best-effort IoT slice for 5000 sensors, core priority 3, lasting 2 hours.",
        {"ran": {"num_ues": 5000, "duration_s": 7200}, "core": {"priority": 3}}),
    TranslationCase(
        "passive voice",
        "A bandwidth of 120 MHz is required in area 4000 and the service should be kept for 40 seconds.",
        {"ran": {"bandwidth_mhz": 120, "tac": 4000, "duration_s": 40}, "core": {}}),
    TranslationCase(
        "drones",
        "Drone fleet of 25 units in tracking area 6000 needs 20 ms latency and 100 Mbps for 15 minutes.",
        {"ran": {"num_ues": 25, "tac": 6000, "latency_ms": 20, "throughput_mbps": 100, "duration_s": 900}, "core": {}}),
    TranslationCase(
        "core latency only",
        "Keep the latency between radio and core under 7 ms.",
        {"ran": {}, "core": {"latency_ms": 7}}),
    TranslationCase(
        "milliseconds and minutes",
        "Low latency gaming: 8 ms on the radio side, 60 MHz, for 1 minute in TA 1000.",
        {"ran": {"latency_ms": 8, "bandwidth_mhz": 60, "duration_s": 60, "tac": 1000}, "core": {}}),
    TranslationCase(
        "long request",
        "Tomorrow there will be a marathon in tracking area 7000. We expect about 2500 spectators, so please "
        "allocate 150 MHz and make sure the throughput is at least 600 Mbps. The event lasts 4 minutes in this "
        "simulation, and the core network should treat it with priority 2.",
        {"ran": {"tac": 7000, "num_ues": 2500, "bandwidth_mhz": 150, "throughput_mbps": 600, "duration_s": 240},
         "core": {"priority": 2}}),
    TranslationCase(
        "decimal values",
        "Use 12.5 MHz with 7.5 ms radio latency for 30 seconds.",
        {"ran": {"bandwidth_mhz": 12.5, "latency_ms": 7.5, "duration_s": 30}, "core": {}}),
    TranslationCase(
        "two latencies informal",
        "radio lag max 10ms, core lag max 4ms, 200 devices",
        {"ran": {"latency_ms": 10, "num_ues": 200}, "core": {"latency_ms": 4}}),
    TranslationCase(
        "school",
        "School exam in area 1000 for 45 minutes, 600 students, 80 MHz.",
        {"ran": {"tac": 1000, "duration_s": 2700, "num_ues": 600, "bandwidth_mhz": 80}, "core": {}}),
    TranslationCase(
        "throughput per device",
        "Provide 200 Mbps for 50 cameras, priority 2 in the core.",
        {"ran": {"throughput_mbps": 200, "num_ues": 50}, "core": {"priority": 2}}),
    TranslationCase(
        "half an hour",
        "Set up 25 MHz in TA 2000 for half an hour.",
        {"ran": {"bandwidth_mhz": 25, "tac": 2000, "duration_s": 1800}, "core": {}}),
]


def compare(expected: dict, actual: dict | None) -> tuple[int, int, list[str]]:
    """Returns (correct fields, expected fields, problems); values the text does not contain count as problems."""
    correct, total, problems = 0, 0, []
    for part in ("ran", "core"):
        exp, act = expected.get(part, {}), (actual or {}).get(part) or {}
        for key, value in exp.items():
            total += 1
            if act.get(key) is not None and abs(float(act[key]) - float(value)) < 1e-6:
                correct += 1
            else:
                problems.append(f"{part}.{key}: expected {value}, got {act.get(key)}")
        for key, value in act.items():
            if key not in exp and value is not None:
                problems.append(f"{part}.{key}: unexpected {value}")
    return correct, total, problems


async def evaluate(translator: IntentTranslator, cases: list[TranslationCase] = CASES) -> str:
    lines = []
    all_correct = all_total = exact = 0
    for case in cases:
        start = time.monotonic()
        actual = await translator.translate_to_rfs(case.expression)
        elapsed = time.monotonic() - start
        correct, total, problems = compare(case.expected, actual)
        if actual is None:
            problems = ["translation failed"]
        all_correct += correct
        all_total += total
        exact += not problems
        status = "OK   " if not problems else "WRONG"
        lines.append(f"[{status}] {case.label:<20} {elapsed:5.1f}s  {correct}/{total} fields"
                     + (f"  -> {'; '.join(problems)}" if problems else ""))
    lines.append(f"\nFields: {all_correct}/{all_total} ({100 * all_correct / all_total:.0f}%), "
                 f"exact translations: {exact}/{len(cases)}")
    return "\n".join(lines)
