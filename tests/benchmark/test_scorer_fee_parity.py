"""Drift guard: the benchmark generator's inline fee schedule must agree
with the shipped fee engine on the same config.

The offline scorer (`src/benchmark/scorer.py`) imports `fee_gst_net` from
the generator, so generator and scorer can never disagree with each other.
This test is what ties that pair to `config/fee_rates.yaml`: if a rate card
changes without the generator following (or vice versa), the benchmark
would silently grade against rates the pipeline no longer charges.
"""

import pytest

from src.benchmark.generator import INSTRUMENT_RATES, fee_gst_net, version_for_date
from src.processing.fee_engine import FeeEngine

_GRID_AMOUNTS = [1, 100, 999, 123_456, 500_000]
_GRID_MERCHANTS = [None, "merch_001", "merch_demo", "merch_unknown"]
_GRID_DATES = ["2024-06-01", "2025-03-31", "2025-04-01", "2025-05-01"]  # v1, v1, v2 boundary, v2


@pytest.mark.parametrize("instrument", sorted(INSTRUMENT_RATES))
@pytest.mark.parametrize("merchant_id", _GRID_MERCHANTS)
@pytest.mark.parametrize("settlement_date", _GRID_DATES)
@pytest.mark.parametrize("amount", _GRID_AMOUNTS)
def test_generator_fee_matches_fee_engine(instrument, merchant_id, settlement_date, amount):
    engine = FeeEngine()
    result = engine.compute_fee(amount, instrument, merchant_id, settlement_date)
    fee, gst, net = fee_gst_net(
        amount, instrument, merchant_id or "", version_for_date(settlement_date)
    )
    assert result.gst_paise == gst
    assert result.fee_paise == fee + gst  # FeeResult.fee_paise is fee+GST by contract
    assert result.net_paise == net
