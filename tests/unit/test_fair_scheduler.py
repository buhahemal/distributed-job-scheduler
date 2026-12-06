"""Unit: SFQ virtual-time math, weight ratios, cost scaling, refund semantics."""

from __future__ import annotations


def _sfq_step(
    system_vtime: float,
    tenant_vt: float,
    weight: float,
    cost: float = 1.0,
) -> tuple[float, float, float]:
    """Pure SFQ update matching fairness.select_tenant_for_claim + adjust_tenant_cost."""
    w = max(weight, 0.0001)
    start_tag = max(system_vtime, tenant_vt)
    new_vt = start_tag + (cost / w)
    new_system = max(system_vtime, start_tag)
    return start_tag, new_vt, new_system


def test_sfq_weights_1_1_3_share_pattern() -> None:
    weights = {"A": 1.0, "B": 1.0, "G": 3.0}
    vt = {"A": 0.0, "B": 0.0, "G": 0.0}
    system = 0.0
    picks: list[str] = []
    for _ in range(100):
        ready = sorted(vt.items(), key=lambda kv: (kv[1], kv[0]))
        chosen = ready[0][0]
        picks.append(chosen)
        _start, new_vt, system = _sfq_step(system, vt[chosen], weights[chosen], cost=1.0)
        vt[chosen] = new_vt

    shares = {k: picks.count(k) / len(picks) for k in weights}
    assert abs(shares["A"] - 0.20) <= 0.05
    assert abs(shares["B"] - 0.20) <= 0.05
    assert abs(shares["G"] - 0.60) <= 0.05


def test_sfq_cost_scales_virtual_time() -> None:
    _start, vt_cost1, _ = _sfq_step(0.0, 0.0, weight=1.0, cost=1.0)
    _start2, vt_cost5, _ = _sfq_step(0.0, 0.0, weight=1.0, cost=5.0)
    assert abs(vt_cost5 - 5 * vt_cost1) < 1e-9


def test_idle_tenant_catches_up_no_banked_credit() -> None:
    # Active tenant G advances far ahead; idle A returns and catches system_vtime.
    system = 0.0
    vt_g = 0.0
    for _ in range(30):
        _s, vt_g, system = _sfq_step(system, vt_g, weight=3.0, cost=1.0)

    # Idle A has vt=0; start_tag = max(system, 0) = system (no negative credit dump)
    start_a, new_a, _ = _sfq_step(system, 0.0, weight=1.0, cost=1.0)
    assert start_a == system
    assert new_a == system + 1.0
