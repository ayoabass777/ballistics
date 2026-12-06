"""The match page pins the same highlight as the reader's Discover (D168: owners get consensus)."""
import pytest

from engine.api.match_detail import _discover_entry, retain_matches_pattern

FX = {"fixture_id": 126533, "home": "Mladost", "away": "Zemun"}


def pat(event, k, n):
    return {"list": "patterns", "team": "Mladost", "event": event, "context": "home", "k": k, "n": n,
            "score": 0.1}


SECTIONS = {
    "patterns": {"default_view": "venue", "all": None,
                 "venue": {"top_results": [], "top_attack_defence": [], "also": [], "see_all": []}},
    "discover": {"list": "patterns", "team": "Mladost", "event": "draw"},
    "discovery": {"fixture": FX, "standout": pat("draw", 4, 8), "sections": {"patterns": pat("draw", 4, 8)}},
    "discovery_consensus": {"fixture": FX, "standout": pat("unbeaten", 6, 8),
                            "sections": {"patterns": pat("unbeaten", 6, 8)}},
}


def pinned(variant):
    view = retain_matches_pattern(SECTIONS, variant)["venue"]
    return [r["event"] for r in view["also"]]


def test_public_page_pins_the_public_pick():
    assert pinned("default") == ["draw"]
    assert _discover_entry(SECTIONS, "default")["event"] == "draw"


def test_owner_page_pins_the_consensus_pick():
    assert pinned("consensus") == ["unbeaten"]
    assert _discover_entry(SECTIONS, "consensus")["event"] == "unbeaten"


def test_owner_page_with_a_market_preview_pins_no_record():
    sec = {**SECTIONS, "discovery_consensus": {**SECTIONS["discovery_consensus"],
           "preview": {"list": "goals", "market": "Match Goals 1-4", "probability": 0.81}}}
    assert retain_matches_pattern(sec, "consensus") == SECTIONS["patterns"]


def test_unknown_variant_is_rejected():
    from engine.api.match_detail import build_match
    with pytest.raises(ValueError):
        build_match(None, 1, variant="nope")
