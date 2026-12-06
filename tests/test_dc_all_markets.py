"""D168: Dixon-Coles prices every market from its goal rates for consensus Discover."""
import pytest

from engine.eval import predict_dixon_coles as dc


def test_matrix_and_markets_are_consistent():
    P = dc.matrix_from_rates(1.6, 0.9, -0.08)
    assert P.sum() == pytest.approx(1.0)
    m = dc.markets_from_matrix(P, "H", "A")
    assert m["H Win"] + m["A Win"] < 1                       # draws left over
    assert m["Match Over 2.5"] + m["Match Under 2.5"] == pytest.approx(1.0)
    assert m["H Over 0.5"] > m["H Over 1.5"] and m["H Win"] > m["A Win"]


def test_calibrated_markets_add_double_chance_and_keep_raw_below_maps(monkeypatch):
    # A map that would clamp everything below 0.62 up to 0.62.
    monkeypatch.setattr(dc, "_points_for_market", lambda m: ([[0.62, 0.62], [0.9, 0.85]], "x"))
    raw = dc.markets_from_matrix(dc.matrix_from_rates(1.6, 0.9, 0.0), "H", "A")
    out = dc.calibrated_markets(1.6, 0.9, 0.0, "H", "A")
    assert out["A Win"] == pytest.approx(raw["A Win"])      # below the map: raw kept
    assert out["H Double Chance"] == pytest.approx(1 - out["A Win"])
    assert out["A Double Chance"] == pytest.approx(1 - out["H Win"])
