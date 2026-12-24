"""The control rule on a simulated resource: does each estimate settle near the real capacity?"""

import itertools
import math
import statistics
from collections import deque
from collections.abc import Callable

from rayferry.control import BASELINE, GROWTH, ROOM, SHORT, WARMUP, Breaker, Resource, Signal


def simulate(capacity: Callable[[int], float], ticks: int, start: float,
             throttles: bool = False, report_delay: int = 1,
             ) -> tuple[list[float], list[float], int]:
    """A work-limited resource: the dispatcher admits up to the estimate each second.

    Ops slow down in proportion to how far admitted demand exceeds capacity. The prediction
    stays the uncongested time, so the observed/predicted ratio is the slowdown: a model too
    slow to absorb it, the hardest case for the rule (the real model takes ~30 s).
    Throttles are reported for report_delay ticks, as units report them when they finish.
    """
    res, sig = Resource(start, floor=1.0), Signal()
    caps, rates, throttled, over = [], [], 0, deque(maxlen=report_delay)
    for t in range(ticks):
        c = capacity(t)
        admitted = res.cap
        slowdown = max(1.0, admitted / c)
        sig.add(slowdown * 100, 100, 100)
        sig.tick()
        over.append(throttles and admitted > c)
        throttled += over[-1]
        hard = 0.7 if any(over) else None
        res.tick(admitted, sig, hard, measured=None if throttles else min(admitted, c))
        caps.append(res.cap)
        rates.append(min(admitted, c))
    return caps, rates, throttled


def test_nic_settles_near_capacity() -> None:
    caps, rates, _ = simulate(lambda t: 1000.0, 300, 300.0)
    steady = rates[60:]
    assert statistics.mean(steady) >= 0.95 * 1000
    assert max(caps[60:]) <= 1.35 * 1000
    assert statistics.pstdev(steady) / statistics.mean(steady) < 0.05


def test_reaches_capacity_quickly_from_a_low_prior() -> None:
    _, rates, _ = simulate(lambda t: 1000.0, 60, 100.0)
    assert rates[-1] >= 0.9 * 1000


def test_throttled_endpoint_stays_near_its_limit() -> None:
    caps, rates, throttled = simulate(lambda t: 500.0, 300, 1750.0, throttles=True)
    assert statistics.mean(rates[30:]) >= 0.8 * 500
    assert throttled / 300 <= 0.2
    assert max(caps[60:]) <= 1.3 * 500


def test_a_cut_estimate_grows_back_quickly_to_near_where_it_was() -> None:
    """From x0.7 at 5% a tick, a store's estimate was below its limit for 8 s, then went
    past it, and was cut again: a sawtooth that ran at 85% of S3's limit."""
    res, sig = Resource(1000.0, slow_start=False), Signal()
    for _ in range(WARMUP + 1):
        sig.add(100, 100, 100)
        sig.tick()
    res.tick(1000.0, sig, hard=0.7)
    caps = []
    for _ in range(12):
        sig.add(100, 100, 100)
        sig.tick()
        res.tick(res.cap, sig)
        caps.append(res.cap)
    assert caps[3] >= 0.9 * 1000  # four ticks, where 5% a tick takes eight
    assert all(b <= 1.02 * a + 1e-9 for a, b in itertools.pairwise(caps[3:]))  # then slowly


def test_an_estimate_waits_for_the_store_to_answer_before_it_grows() -> None:
    """Parts of 17 GB files took ten seconds to copy. Asked for 25% more each second until
    then, S3 went from 3,500 requests a second to 13,000 and throttled the whole cluster."""
    res, sig, sent = Resource(3500.0), Signal(), deque([0.0] * 10, maxlen=10)
    for t in range(40):
        served = sent[0]
        sent.append(min(res.cap, 5000.0))
        sig.add(100, 100, 100)  # other, quick requests: the signal is ready from the start
        sig.tick()
        res.tick(res.cap, sig, measured=served)
        if t < 9:
            assert res.cap == 3500.0
    assert 5000.0 <= res.cap <= 1.5 * 5000  # then it finds the limit


def test_a_stores_estimate_climbs_with_what_it_served_last_second() -> None:
    """Held to ROOM times a ~5 s mean of what a store served, which trails a climbing rate by
    about half, a store's estimate grew some 7% a second, and keys over ten prefixes, which S3
    serves ten times the requests of one, were copied at half of what it took. Until its first
    cut, the last second the store served counts as well."""
    def climb(latest: bool) -> int:
        res, sig, mean = Resource(5500.0), Signal(), 0.0
        for t in range(60):
            served = min(res.cap, 55_000.0)
            mean += SHORT * (served - mean)
            sig.add(100, 100, 100)
            sig.tick()
            res.tick(res.cap, sig, measured=mean, smooth=True, latest=served if latest else 0.0)
            if res.cap >= 50_000.0:
                return t
        return 60

    assert climb(latest=True) <= 12 and climb(latest=False) >= 2 * climb(latest=True)


def test_late_throttle_reports_cut_once() -> None:
    """Units report throttles when they finish, up to a unit's run after the load that drew
    them: those reports were already answered by the last cut and must not compound it."""
    caps, rates, _ = simulate(lambda t: 500.0, 300, 1750.0, throttles=True, report_delay=5)
    assert min(caps[60:]) >= 0.6 * 500
    assert statistics.mean(rates[60:]) >= 0.75 * 500


def test_lost_packets_do_not_cut_below_what_was_just_carried() -> None:
    """A link that always lost 3% was cut every few seconds, to a third of its speed."""
    res, sig = Resource(1000.0, floor=1.0), Signal()
    for _ in range(60):
        sig.add(100, 100, 100)
        sig.tick()
        res.tick(900.0, sig, 0.85, measured=900.0)
    assert res.cap >= 900.0
    throttled = Resource(1000.0, floor=1.0)  # a store gives no such counter: cut as before
    throttled.tick(900.0, sig, 0.7)
    assert throttled.cap == 700.0


def test_burst_credits_running_out() -> None:
    caps, rates, _ = simulate(lambda t: 1000.0 if t < 120 else 500.0, 300, 300.0)
    assert max(caps[150:]) <= 1.35 * 500
    assert statistics.mean(rates[150:]) >= 0.9 * 500


def ticks(sig: Signal, ratios: list[float], ops: float = 100) -> None:
    for ratio in ratios:
        sig.add(ratio, 1.0, ops)
        sig.tick()


def test_signal_needs_enough_ops_before_acting() -> None:
    """About five ops in any 5 s is too few to trust: a sharp rise is not acted on."""
    sig = Signal()
    for ratio in [1.0] * 20 + [3.0] * 10:
        ticks(sig, [ratio], ops=1)
        assert not sig.ready and not sig.congested


def test_no_congestion_during_warm_up() -> None:
    sig = Signal()
    ticks(sig, [1.0] * 3 + [3.0] * (WARMUP - 4))
    assert not sig.congested  # a sharp rise, but one ready tick short of WARMUP
    ticks(sig, [3.0])
    assert sig.congested


def test_a_model_converging_from_pessimistic_priors_is_not_congestion() -> None:
    """Ops faster than predicted at first, then as predicted once the model has learned."""
    sig = Signal()
    for i in range(40):
        ticks(sig, [min(1.0, 0.5 + 0.05 * i)])
        assert not sig.congested


def test_the_baseline_is_the_last_minute_of_time() -> None:
    """Load that stays up longer than the window is the new normal (growth past the hardware
    is held back by measured delivery and throttles). Seconds in which no op finished count
    toward the minute: by ops alone, the uncongested start would still be in the window."""
    sig = congested_signal()
    for _ in range(BASELINE // 2 + 3):  # ops finish every other second
        ticks(sig, [3.0], ops=10)
        sig.tick()
    assert sig.ready and not sig.congested


def test_breaker_opens_on_errors_then_half_opens() -> None:
    b = Breaker()
    b.record(0.0, 100, 50)
    assert not b.allows(1.0, 0)
    assert b.allows(6.0, 0)  # half open: one unit at a time
    assert not b.allows(6.0, 1)
    b.record(20.0, 100, 0)
    assert b.level == 0 and b.allows(20.0, 3)


def test_a_node_gets_more_than_a_trial_only_once_one_has_succeeded() -> None:
    """Ten seconds after a pause it got a full load again, whatever the trial had shown, or if
    there had been none."""
    b = Breaker()
    b.record(0.0, 100, 50)
    assert b.allows(60.0, 0) and not b.allows(60.0, 1)
    b.record(60.0, 0, 0)  # a tick with nothing to report
    assert not b.allows(61.0, 1)
    b.record(61.0, 3, 3)  # the trial fails, small as it was: pause for twice as long
    assert not b.allows(70.0, 0) and b.allows(72.0, 0)
    b.record(80.0, 3, 0)
    assert b.allows(80.0, 5)


def test_a_node_on_trial_that_does_well_is_not_kept_on_trial() -> None:
    """Put on trial between two ticks in which nearly everything went well, it had no level to
    come down from, and got one unit at a time from then on."""
    b = Breaker(trial=True)
    b.record(0.0, 100, 1)
    assert b.allows(0.0, 5)


def congested_signal() -> Signal:
    sig = Signal()
    for ratio in [1.0] * 12 + [3.0] * 3:  # as predicted past warm-up, then three times slower
        sig.add(ratio, 1.0, 100)
        sig.tick()
    assert sig.congested
    return sig


def test_a_steadily_wrong_model_is_not_congestion() -> None:
    """A model still learning an endpoint can be off by a constant factor: no load change."""
    sig = Signal()
    for _ in range(60):
        sig.add(3.0, 1.0, 100)
        sig.tick()
    assert sig.ready and not sig.congested


def test_an_unused_estimate_is_left_alone() -> None:
    """A disk an S3 -> S3 copy never touches measures only background I/O: no evidence."""
    res, sig = Resource(5e8, floor=1e6), congested_signal()
    for _ in range(30):
        sig.add(3.0, 1.0, 100)
        sig.tick()
        res.tick(0.0, sig, measured=2e5)
    assert res.cap == 5e8


def test_slow_first_ops_are_not_congestion() -> None:
    """Workers starting and a model on its priors make the first ops slow; the counters lag."""
    res, sig = Resource(800.0, floor=1.0), Signal()
    for t in range(8):
        sig.add(300.0, 100.0, 50)
        sig.tick()
        res.tick(res.cap, sig, measured=100.0 * t)
    assert res.cap >= 800.0


def test_remote_congestion_cuts_only_an_endpoint_carrying_the_load() -> None:
    sig = congested_signal()
    known, unknown = Resource(500.0, floor=1.0), Resource(math.inf, floor=1.0)
    for _ in range(30):
        sig.add(3.0, 1.0, 100)
        sig.tick()
        known.tick(0.0, sig, remote=True)
        unknown.tick(0.0, sig, remote=True)
    assert known.cap == 500.0 and math.isinf(unknown.cap)
    known.tick(100.0, sig, remote=True)  # lightly used: not what is congested
    unknown.tick(400.0, sig, remote=True)  # a first limit: just under the load it carries
    assert known.cap == 500.0 and unknown.cap == 0.85 * 400.0


def test_one_unit_alone_does_not_shrink_an_estimate() -> None:
    """Packing lets one unit past a full estimate; cutting further cannot reduce that load."""
    res, sig = Resource(100.0, floor=1.0), congested_signal()
    for _ in range(30):
        sig.add(3.0, 1.0, 100)
        sig.tick()
        res.tick(400.0, sig, measured=90.0, units=1)
    assert res.cap == 100.0


def test_decreases_wait_for_the_last_one_to_take_effect() -> None:
    res, sig, reasons = Resource(1000.0, floor=1.0), congested_signal(), []
    for _ in range(20):  # binding and congested throughout: cuts at 0, 5, 10, 15
        sig.add(3.0, 1.0, 100)
        sig.tick()
        reasons.append(res.tick(res.cap, sig))  # no counter: with one, cuts stop at its peak
    assert [r for r in reasons if r] == ["congested, 2 units"] * 4
    assert math.isclose(res.cap, 1000.0 * 0.85**4)


def test_delivery_is_judged_over_seconds_not_one() -> None:
    """Disk writes land in bursts (0.1 to 1,160 MB/s second to second on one node): a slow
    second must not hold back an estimate the last few seconds show is in full use."""
    res, sig = Resource(1000.0), Signal()
    ticks(sig, [1.0] * 12)
    for measured in (1300.0, 600.0, 1300.0, 600.0):
        res.tick(0.0, sig, measured=measured)  # not yet binding: nothing changes
    res.tick(1000.0, sig, measured=600.0)  # binding; the last five seconds average 880
    assert res.cap > 1000.0


def test_an_estimate_that_held_work_back_grows_while_the_hardware_keeps_up() -> None:
    """CPU shares rounded up the ladder filled a node at 80% of its NIC estimate: never the
    85% that growth needed, so a 1.56 GB/s NIC stayed at 1 GB/s. The estimate that set the
    refused unit's share is binding, and grows while what was admitted is delivered."""
    sig = Signal()
    ticks(sig, [1.0] * 12)
    keeps_up, behind, idle = Resource(1000.0), Resource(1000.0), Resource(1000.0)
    keeps_up.tick(800.0, sig, measured=790.0, blocked=True)
    behind.tick(800.0, sig, measured=500.0, blocked=True)  # the hardware is the limit
    idle.tick(800.0, sig, measured=790.0)  # nothing waited on it
    assert keeps_up.cap > 1000.0 and behind.cap == idle.cap == 1000.0


def test_a_slowdown_does_not_cut_an_estimate_below_what_its_counter_carried() -> None:
    """A full card slows every op through it. Cut by 15% every 5 s, a 1.56 GB/s card's estimate
    fell to 1.16 GB/s while it carried 1.5: work it could have taken was held back. Cuts stop
    at the most the counter showed in 10 s; with no counter, they go on as before."""
    counted, uncounted, sig = Resource(1000.0), Resource(1000.0), congested_signal()
    for _ in range(30):
        sig.add(3.0, 1.0, 100)
        sig.tick()
        counted.tick(1000.0, sig, measured=900.0)
        uncounted.tick(1000.0, sig)
    assert counted.cap == 900.0
    assert math.isclose(uncounted.cap, 1000.0 * 0.85**6)


def test_an_estimate_grows_no_further_than_room_past_what_it_carried() -> None:
    """Units fill a node short of its estimates, so a card's estimate that held work back went
    on growing while the card kept up with what was admitted: to 2.81 GB/s on a 1.56 GB/s card.
    Then nothing on the node looked full, and its slowdown was blamed on a store."""
    sig = Signal()
    ticks(sig, [1.0] * 12)
    res = Resource(1000.0)
    for _ in range(30):
        res.tick(0.8 * res.cap, sig, measured=min(0.8 * res.cap, 1560.0), blocked=True)
    assert 1560.0 < res.cap <= ROOM * 1560.0


def test_a_counter_lets_an_estimate_grow_before_its_signal_is_ready() -> None:
    """Units of large parts finish a few ops a second, too few for the signal: a node's card
    estimate, a quarter of the card, never grew. What the counter shows is evidence enough."""
    sig = Signal()
    ticks(sig, [1.0] * 30, ops=1)
    assert not sig.ready
    counted, uncounted = Resource(400.0), Resource(400.0)
    counted.tick(400.0, sig, measured=400.0)
    uncounted.tick(400.0, sig)
    assert counted.cap == 400.0 * GROWTH and uncounted.cap == 400.0


def test_a_first_estimate_from_a_slowdown_elsewhere_is_no_less_than_what_was_carried() -> None:
    sig = congested_signal()
    counted, uncounted = Resource(math.inf), Resource(math.inf)
    counted.tick(1000.0, sig, remote=True, measured=950.0)
    uncounted.tick(1000.0, sig, remote=True)
    assert counted.cap == 950.0 and uncounted.cap == 850.0


def test_a_counter_in_full_use_marks_the_estimate_binding_but_does_not_grow_it() -> None:
    """Whatever was admitted, an estimate whose counter shows it 85% used explains a slowdown.
    It grows only on what was admitted: what the counter shows may be someone else's load."""
    sig = Signal()
    ticks(sig, [1.0] * 12)
    full, light = Resource(1000.0), Resource(1000.0)
    full.tick(100.0, sig, measured=900.0)
    light.tick(100.0, sig, measured=500.0)
    assert full.binding and not light.binding
    assert full.cap == light.cap == 1000.0


def test_a_nodes_cpus_estimate_grows_past_them_while_they_are_not_busy() -> None:
    """Units of a function on 1-16 MB files held all 32 CPUs of a node and used 23 to 29: they
    wait on reads and writes. The estimate grows past the CPUs there are, so each unit's share
    of it is smaller and more run, while they are not busy; a slowdown cuts it only once they
    are. Before, it stayed at the 32 CPUs, and a pack's ops slowed by its full card cut it to
    the 12 CPUs they used."""
    sig = Signal()
    ticks(sig, [1.0] * 12)
    cpus = Resource(32.0, ceiling=64.0)
    for _ in range(10):  # units use three quarters of what they hold
        cpus.tick(cpus.cap, sig, measured=min(0.75 * cpus.cap, 30.0), owns=32.0)
    assert cpus.cap > 40.0
    grown, sig = cpus.cap, congested_signal()
    cpus.tick(grown, sig, measured=26.0, owns=32.0, units=8)  # slower, but not the CPUs'
    assert cpus.cap == grown
    for _ in range(5):
        cpus.tick(grown, sig, measured=31.5, owns=32.0, units=8)
    assert cpus.cap < grown


def test_a_nodes_cpus_are_busy_by_how_many_there_are_not_by_the_estimate() -> None:
    """An 8-CPU node's estimate starts at 90% of them, 7.2. Units that held every CPU and used
    6.9 used 96% of it: judged against the estimate the CPUs were busy, and it never grew."""
    sig = Signal()
    ticks(sig, [1.0] * 12)
    cpus = Resource(7.2, ceiling=16.0)
    for _ in range(3):
        cpus.tick(6.0, sig, measured=6.9, owns=8.0, blocked=True)
    assert cpus.cap > 8.0
    full = Resource(7.2, ceiling=16.0)
    for _ in range(3):
        full.tick(6.0, sig, measured=7.8, owns=8.0, blocked=True)
    assert full.cap == 7.2
