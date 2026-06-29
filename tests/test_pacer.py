from ratelimit_adjuster.pacer import Pacer


async def test_pacer_spaces_requests_by_interval(vclock):
    pacer = Pacer(10.0, clock=vclock.now, sleep=vclock.sleep)  # 0.1s interval
    await pacer.acquire()  # first emits immediately
    t0 = vclock.now()
    await pacer.acquire()
    await pacer.acquire()
    # two more acquires => ~2 intervals of virtual time elapsed
    assert abs((vclock.now() - t0) - 0.2) < 1e-9


async def test_pacer_rate_change_takes_effect(vclock):
    pacer = Pacer(10.0, clock=vclock.now, sleep=vclock.sleep)
    await pacer.acquire()       # emit; next slot was scheduled at the OLD interval
    pacer.set_rate(2.0)         # 0.5s interval
    await pacer.acquire()       # consumes the already-scheduled (old-interval) slot
    t0 = vclock.now()
    await pacer.acquire()       # this gap reflects the NEW interval
    assert abs((vclock.now() - t0) - 0.5) < 1e-9


async def test_pacer_does_not_burst_after_falling_behind(vclock):
    pacer = Pacer(5.0, clock=vclock.now, sleep=vclock.sleep)
    await pacer.acquire()
    vclock.t += 10.0  # simulate the loop being blocked for a long time
    # Next acquire should emit immediately (we're behind) without trying to
    # "catch up" by firing a burst — it rebases on now.
    await pacer.acquire()
    t0 = vclock.now()
    await pacer.acquire()
    assert abs((vclock.now() - t0) - 0.2) < 1e-9
