from ratelimit_adjuster.client import Outcome
from ratelimit_adjuster.config import MonitorConfig
from ratelimit_adjuster.controller import AIMDController


def make_config(**kw):
    base = dict(url="http://x", min_interval=0.001, max_interval=10.0)
    base.update(kw)
    return MonitorConfig(**base)


def test_increase_after_success_streak():
    cfg = make_config(aimd_success_streak=3, aimd_increase_factor=0.1)
    ctrl = AIMDController(cfg, initial_rate=5.0, ceiling=10.0)
    start = ctrl.rate
    for _ in range(2):
        ctrl.on_result(Outcome.OK)
    assert ctrl.rate == start  # not yet
    ctrl.on_result(Outcome.OK)  # third success -> increase
    assert ctrl.rate > start


def test_multiplicative_decrease_on_rate_limit():
    cfg = make_config(aimd_decrease_factor=0.5)
    ctrl = AIMDController(cfg, initial_rate=8.0, ceiling=10.0)
    ctrl.on_result(Outcome.RATE_LIMITED)
    assert ctrl.rate == 4.0


def test_transient_does_not_change_rate():
    cfg = make_config(aimd_success_streak=1)
    ctrl = AIMDController(cfg, initial_rate=5.0, ceiling=10.0)
    ctrl.on_result(Outcome.TRANSIENT)
    assert ctrl.rate == 5.0


def test_rate_limited_resets_streak():
    cfg = make_config(aimd_success_streak=3, aimd_increase_factor=0.5)
    ctrl = AIMDController(cfg, initial_rate=5.0, ceiling=10.0)
    ctrl.on_result(Outcome.OK)
    ctrl.on_result(Outcome.OK)
    ctrl.on_result(Outcome.RATE_LIMITED)  # resets streak
    pre = ctrl.rate
    ctrl.on_result(Outcome.OK)
    ctrl.on_result(Outcome.OK)
    assert ctrl.rate == pre  # streak restarted, no increase yet


def test_increase_is_bounded_near_ceiling():
    cfg = make_config(aimd_success_streak=1, aimd_increase_factor=0.5,
                      aimd_probe_ceiling_factor=1.05)
    ctrl = AIMDController(cfg, initial_rate=9.5, ceiling=10.0)
    for _ in range(50):
        ctrl.on_result(Outcome.OK)
    assert ctrl.rate <= 10.0 * 1.05 + 1e-9


def test_rate_clamped_to_config_bounds():
    cfg = make_config(min_interval=0.1, max_interval=2.0, aimd_decrease_factor=0.1)
    ctrl = AIMDController(cfg, initial_rate=cfg.min_rate, ceiling=cfg.max_rate)
    for _ in range(20):
        ctrl.on_result(Outcome.RATE_LIMITED)
    assert ctrl.rate >= cfg.min_rate  # never below floor
