"""Deterministic baseline for the intent translation: regular expressions instead of an LLM.

Written from the RFS fields and common ways of writing them (units, "TA"/"tracking area", "core ..." context),
not tuned per test sentence. Used by experiments/evaluate_llm.py --regex to show what a rule-based extractor
achieves on the same test set.
"""

import re

from idmo_system.communication.api import ResourceFacingService

NUM = r"(\d+(?:\.\d+)?)"
WORDS = {"one": 1, "two": 2, "three": 3, "four": 4, "five": 5, "six": 6, "seven": 7, "eight": 8, "nine": 9,
         "ten": 10, "fifteen": 15, "twenty": 20, "thirty": 30, "forty": 40, "fifty": 50, "sixty": 60, "ninety": 90,
         "a": 1, "an": 1}
UNIT_S = {"s": 1, "sec": 1, "secs": 1, "second": 1, "seconds": 1, "min": 60, "mins": 60, "minute": 60,
          "minutes": 60, "h": 3600, "hour": 3600, "hours": 3600}
DEVICES = r"(?:users?|devices?|ues?|phones?|sensors?|robots?|cameras?|students?|spectators?|units?|terminals?)"


def _number(token: str) -> float | None:
    token = token.lower()
    if token in WORDS:
        return WORDS[token]
    try:
        return float(token)
    except ValueError:
        return None


def extract(text: str) -> dict:
    t = text.lower()
    ran, core = {}, {}

    if m := re.search(NUM + r"\s*(?:mhz|megahertz)", t):
        ran["bandwidth_mhz"] = float(m.group(1))
    if m := re.search(NUM + r"\s*(gbps|mbps)", t):
        ran["throughput_mbps"] = float(m.group(1)) * (1000 if m.group(2) == "gbps" else 1)
    if m := re.search(r"(\d+)\s+(?:connected\s+)?" + DEVICES + r"\b", t):
        ran["num_ues"] = int(m.group(1))
    if m := re.search(r"\b(?:tac|ta|tracking area|area)\s*(\d+)", t):
        ran["tac"] = int(m.group(1))

    if m := re.search(r"half an? (minute|hour)", t):
        ran["duration_s"] = UNIT_S[m.group(1)] / 2
    else:
        for m in re.finditer(r"(\d+(?:\.\d+)?|[a-z]+)\s*(seconds?|secs?|minutes?|mins?|hours?|s|h)\b", t):
            value = _number(m.group(1))
            if value is not None:
                ran["duration_s"] = value * UNIT_S[m.group(2)]
                break

    # Latencies: a value counts for the CORE when "core" appears shortly before it, otherwise for the RAN.
    for m in re.finditer(NUM + r"\s*ms\b", t):
        context = t[max(0, m.start() - 30):m.start()]
        target = core if "core" in context and "radio" not in context.split("core")[-1] else ran
        target.setdefault("latency_ms", float(m.group(1)))

    if m := re.search(r"priority\s*(\d+)", t):
        core["priority"] = int(m.group(1))
    elif re.search(r"highest (?:\w+ )?priority", t):
        core["priority"] = 1
    return {"ran": ran, "core": core}


class RegexTranslator:
    """Same interface as IntentTranslator."""

    async def translate_to_rfs(self, expression: str) -> dict | None:
        try:
            return ResourceFacingService(**extract(expression)).model_dump()
        except Exception:
            return None
