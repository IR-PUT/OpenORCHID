import pytest
from pydantic import ValidationError

from idmo_system.communication.api import ResourceFacingService


@pytest.mark.parametrize("rfs", [
    {},                                                   # no requirement at all
    {"ran": {}, "core": {}},
    {"ran": {"bandwidth_mhz": -40}},                      # negative / zero values
    {"ran": {"duration_s": 0}},
    {"ran": {"num_ues": 0}},
    {"core": {"priority": 0}},                            # priority 1 (highest) .. 10
    {"core": {"latency_ms": 50_000}},                     # beyond any plausible value
    {"ran": {"tac": 2 ** 24}},                            # TAC has 24 bits
])
def test_implausible_rfs_is_rejected(rfs):
    with pytest.raises(ValidationError):
        ResourceFacingService.model_validate(rfs)


def test_plausible_rfs_is_accepted():
    rfs = ResourceFacingService.model_validate(
        {"ran": {"bandwidth_mhz": 40, "tac": 1000, "duration_s": 20}, "core": {"priority": 1, "latency_ms": 5}})
    assert rfs.ran.bandwidth_mhz == 40 and rfs.core.latency_ms == 5
