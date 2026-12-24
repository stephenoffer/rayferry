"""Capacity estimates and the one rule that tunes all of them."""

from __future__ import annotations

import logging
import math
from collections import deque
from dataclasses import dataclass, field
from typing import Any

SHORT = 1 - math.exp(-1 / 5)  # per-second EWMA weight, ~5 s window
BASELINE = 60  # ticks the lowest recent average is remembered
BINDING = 0.85
CONGESTED = 1.3
MIN_OPS = 8.0
WARMUP = 10  # ticks a signal must be ready before it can report congestion
KNEE = 0.9  # of where an estimate was last cut: grown back to it quickly, then slowly
FULL = 0.95  # of a node's CPUs, used over 5 s: they are busy
COOLDOWN = 5  # ticks between decreases: about one unit's run, so the last cut can show
# How far past the most it carried in 10 s an estimate with a counter may grow. Without a limit a
# 1.56 GB/s card's estimate grew to 2.81, and with nothing on the node looking full, the card's
# slowdown was blamed on the disk behind it. Units fill a node at 2/3 to 4/5 of its estimates, so
# with much less room an estimate could not grow at all. In the simulated runs of tests/sim.py,
# 1.5, 2, 3 or no limit changed run times by under 10%.
ROOM = 1.5
# An estimate's growth a tick in slow start. Where a node's counter caps it at ROOM times what
# was carried, x1.25 took 18 s to take an 8-CPU node's card from the guess for it, 0.36 GB/s,
# to its 1.56: about a third of a 30 s copy. A store answers a unit's run later, and at x1.5
# deletes went to 57% past S3's limit before it showed.
GROWTH, STORE_GROWTH = 1.5, 1.25
# Ticks of what was admitted kept, to set against a measure that comes later.
LAG = 30

log = logging.getLogger("rayferry")


@dataclass
class Signal:
    """Congestion: observed over predicted op time, a ~5 s average against a baseline: the
    lowest that average has been in the last minute (as BBR takes its base delay from the
    minimum RTT), but never below 1, which is how the endpoint behaved over the model's last
    ~30 s: the short average rising above the longer picture of the same load.

    Queueing raises op times above the baseline and keeps them there however slowly the load
    grew. A model that predicts too fast by a steady factor, as it may while it learns a new
    endpoint, lifts the baseline with it; one that predicts too slow is converging, and its
    rise to 1 is not congestion. The first WARMUP ready ticks never count: workers starting
    and connections opening make the first ops slow without anything being overloaded.
    """

    short: float = 1.0
    lows: deque[float] = field(default_factory=lambda: deque(maxlen=BASELINE))
    recent: float = 0.0  # ops seen in roughly the last 5 s
    warm: int = 0  # consecutive ticks it has been ready
    started: bool = False
    _observed: float = 0.0
    _predicted: float = 0.0
    _ops: float = 0.0
    last: float = 0.0  # ops seen in the last tick

    def add(self, observed: float, predicted: float, ops: float) -> None:
        self._observed += observed
        self._predicted += predicted
        self._ops += ops

    def tick(self) -> None:
        if self._predicted > 0:
            ratio = self._observed / self._predicted
            if not self.started:
                self.short, self.started = ratio, True
            self.short += SHORT * (ratio - self.short)
        if self.started:  # every tick, data or not, so the window is a minute of time
            self.lows.append(self.short)
        self.recent = self.recent * (1 - SHORT) + self._ops
        self.last = self._ops
        self.warm = self.warm + 1 if self.ready else 0
        self._observed = self._predicted = self._ops = 0.0

    @property
    def ready(self) -> bool:
        return self.recent >= MIN_OPS

    @property
    def congested(self) -> bool:
        baseline = max(min(self.lows, default=1.0), 1.0)
        return self.warm >= WARMUP and self.short > CONGESTED * baseline


@dataclass
class Resource:
    """A capacity estimate. inf means no limit has been observed yet."""

    cap: float
    floor: float = 0.0
    ceiling: float = math.inf
    slow_start: bool = True
    cooldown: int = 0  # ticks until the next decrease may happen
    peaks: deque[float] = field(default_factory=lambda: deque(maxlen=10))
    smoothed: float = 0.0  # what was admitted, averaged as a store's served requests are
    admits: deque[float] = field(default_factory=lambda: deque(maxlen=LAG))
    binding: bool = False  # in the last step: 85% used, by what was admitted or counted
    knee: float = 0.0  # where it was when last cut: where the limit showed itself

    def tick(self, admitted: float, sig: Signal, hard: float | None = None,
             remote: bool = False, measured: float | None = None, units: int = 2,
             blocked: bool = False, running: float | None = None, lag: int = 0,
             smooth: bool = False, owns: float = 0.0, latest: float = 0.0) -> str:
        """One control step from this second's admitted demand and its congestion signal.

        `admitted` is what the dispatcher let run against this estimate; `measured`, where a
        counter exists, is what the hardware actually did, or the requests a store finished: a
        store's answers lag by as long as its requests take, and growing meanwhile overshoots.

        An estimate is binding when it is 85% used or `blocked`, the reason a waiting unit was not
        sent: units are coarse, and CPU shares rounded up the ladder fill a node at ~80% of its
        estimates. `self.binding` also counts one whose counter shows it 85% used, whatever was
        admitted: a slowdown then is its own, not a store's. Grow a binding estimate
        while the hardware keeps up with what was admitted (85% of it, judged on the latest second
        or the ~5 s mean, as counters are bursty) and nothing is congested: xGROWTH in slow start,
        then +5%, and where a counter exists to no more than ROOM times what it carried in 10 s.
        A counter is evidence enough without the signal, which needs a few ops a second: units
        of large parts send fewer, and an estimate a quarter of its card's speed never grew.

        Decrease only an estimate that is binding, with `units` (at least two) running
        against it, at most once per COOLDOWN ticks: x0.85 when congested, or down to the
        measured 10 s peak if that is far below (burst credits running out). Not a store's:
        what it served is told as units end, and units of parts of 3 GB files copied inside S3
        ran 20 s, the first ones all at once; cut to the 8 requests a second the store had
        served by then, it was given 3 units at a time for the rest of the run. One unit alone
        cannot congest anything by concurrency, and an estimate that is not binding is not
        what limits the work. A remote bottleneck gives an endpoint with no estimate yet its
        first one, 85% of the load it carries. Hard signals (throttles, retransmits) multiply
        directly, also once per COOLDOWN: a unit reports throttles when it finishes, up to a
        unit's run after the load that drew them, and those were answered by the last cut. No
        decrease goes below the 10 s peak where a counter gives one: the hardware did carry that
        much, and an estimate cut below it sends less than the hardware takes, for no gain.
        What the hardware must keep up with is the least admitted in this tick and the `lag`
        before it, of what has started (`running`): units take a while to start and get going.
        A node's new worker process took a second, and an estimate whose first units ran a
        second each never saw its card carry 85% of them, and grew every fourth second; held to
        what had started, every other second. Against a `smooth` measure, a store's served
        requests, a ~5 s mean of what units reported as they ended, it is what was admitted
        averaged the same way, `lag` ticks before: held to what was admitted that second, a
        store's estimate took 70 s to grow tenfold, and held to the least admitted in the last
        8, it grew while what the store served fell to half of what was admitted.
        `latest`, a store's requests served in the last second, also sets how far it may grow
        until its first cut: the ~5 s mean trails a climbing rate by about half, and held to
        ROOM times that, a store's estimate grew some 7% a tick and took over half a minute to
        find ten prefixes' worth of S3. After a cut, the mean alone.
        Returns why the estimate went down, or "".
        """
        counted, measured = measured is not None, admitted if measured is None else measured
        self.peaks.append(measured)
        self.cooldown = max(0, self.cooldown - 1)
        old, unknown = self.cap, math.isinf(self.cap)
        peak = max(self.peaks)
        # Not below what the hardware carried: in its busiest second in 10, by a counter; by a
        # store's served requests, a ~5 s mean of lumps as units end, as served lately. Their
        # most in 10 s was past what the store took: cuts that stopped there left a store's
        # deletes at 3,900 a second where it took 3,500, and the last ones throttled waited.
        carried = (measured if smooth else peak) if counted else 0.0
        binding = not unknown and (blocked or admitted >= BINDING * old)
        self.binding = binding or (counted and not unknown and measured >= BINDING * old)
        recent = list(self.peaks)[-5:]
        if smooth:
            self.smoothed += SHORT * (admitted - self.smoothed)
            self.admits.append(self.smoothed)
            expected = self.admits[max(0, len(self.admits) - 1 - lag)]
            delivering = measured >= BINDING * min(old, expected)
        else:
            self.admits.append(admitted)
            expected = min(list(self.admits)[-1 - lag:])
            if running is not None:
                expected = min(expected, running)
            delivering = max(measured, sum(recent) / len(recent)) >= BINDING * min(old, expected)
        # owns: the most its counter can show, a node's CPUs. A slowdown is this estimate's
        # only where its counter shows them busy: a pack's ops slowed by a full card had its
        # CPUs' estimate cut from 28.8 to the 12 they used. Under that, units use less than
        # they said, waiting on reads and writes, and it may grow past the CPUs there are, for
        # their shares of it to be smaller: units of a function on 1-16 MB files held all 32
        # CPUs of a node and used 23 to 29. Busy by the CPUs, not the estimate: one that
        # starts at 90% of them held tiny files' copies on 8 CPUs to 6.8 for 13 s.
        busy = not owns or sum(recent) / len(recent) >= FULL * owns
        cut = sig.congested and not self.cooldown and units > 1 and busy
        if owns:
            delivering = not busy
        why = ""
        if hard is not None:
            base = measured if unknown else old
            if base <= 0 or self.cooldown:
                return ""
            self.cap, why = max(base * hard, min(base, carried)), "hard signal"
        elif cut and binding and peak > 0 and old > 1.5 * peak and not smooth:
            self.cap, why = peak, f"congested, down to the 10 s peak, {units} units"
        elif cut and binding:
            self.cap, why = max(old * 0.85, min(old, carried)), f"congested, {units} units"
        elif cut and remote and unknown and admitted > 0:
            self.cap, why = max(0.85 * admitted, carried), f"congested elsewhere, {units} units"
        elif binding and delivering and (sig.ready or counted) and not sig.congested:
            # Back quickly to near where it was last cut, slowly past it: from x0.7 at 5% a
            # tick, a store's estimate was below its limit for 8 s, then went 25% past it, and
            # was cut again; a sawtooth that ran at 85% of S3's limit. Back to 95% of it, a
            # store's estimate was throttled more than a second in four.
            after = 1.1 if old < KNEE * self.knee else 1.02 if old < 1.1 * self.knee else 1.05
            grown = old * ((STORE_GROWTH if smooth else GROWTH) if self.slow_start else after)
            fresh = latest if self.slow_start else 0.0  # until the first cut
            self.cap = min(grown, max(old, ROOM * max(peak, fresh))) if counted else grown
        else:
            return ""
        if self.cap < old:
            self.slow_start, self.cooldown, self.knee = False, COOLDOWN, old
        self.cap = min(max(self.cap, self.floor), self.ceiling)
        return why if self.cap < old else ""


def step(name: str, res: Resource, admitted: float, sig: Signal, **kw: Any) -> str:
    """One control step for an estimate; log why when it goes down, and return it."""
    old = res.cap
    if why := res.tick(admitted, sig, **kw):
        log.info("%s %.3g -> %.3g: %s, ops %.2fx predicted", name, old, res.cap, why, sig.short)
    return why


@dataclass
class Breaker:
    """Stops sending work to a node where more than a fifth of requests fail. After a pause it
    gets one unit at a time until one goes well. Each further failure doubles the pause."""

    level: int = 0
    until: float = 0.0  # units sent before this say nothing new, and are not recorded
    trial: bool = False

    def record(self, now: float, ops: float, errors: float) -> None:
        if ops < (1 if self.trial else 10):
            return
        if errors / ops > 0.2:
            self.level += 1
            self.until, self.trial = now + min(5.0 * 2 ** (self.level - 1), 300.0), True
        else:
            self.level, self.trial = max(self.level - 1, 0), False

    def allows(self, now: float, running: int) -> bool:
        return now >= self.until and (not self.trial or running == 0)
