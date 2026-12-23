"""Endpoint cost model: per-op time a + s/b and CPU c0 + c1*s, fitted online.

Each (endpoint, side, type) key keeps sufficient statistics that decay with time. Estimates
are shrunk toward the (endpoint, side) parent and then toward a prior, with pseudo-counts, so
a type that behaves like its parent collapses into it and an unseen one starts from it.
"""

from __future__ import annotations

import time
from dataclasses import asdict, dataclass

from rayferry.meta import StatKey, Stats

# Seconds: the model is a ~30 s picture of how each endpoint behaves now, under whatever load
# the run puts on it, and the long window congestion is measured against (the signal is ~5 s).
HALF_LIFE = 30.0


@dataclass(frozen=True, slots=True)
class Params:
    a: float  # seconds per op
    beta: float  # seconds per byte (1 / single-stream bandwidth)
    c0: float  # CPU seconds per op
    c1: float  # CPU seconds per byte

    def time(self, size: float) -> float:
        return self.a + size * self.beta

    def cpu(self, size: float) -> float:
        return self.c0 + size * self.c1


_OBJECT = {
    "r": Params(0.030, 1 / 80e6, 0.002, 1 / 1.5e9),
    "w": Params(0.040, 1 / 60e6, 0.003, 1 / 1.2e9),
    "c": Params(0.100, 1 / 50e6, 0.001, 0.0),  # S3 copies ran ~25 MB/s a request, 2,600 at once
    "m": Params(0.040, 0.0, 0.002, 0.0),
    "u": Params(0.060, 5e-4, 0.003, 2e-5),  # per part, of a finalize
    "d": Params(0.050, 5e-4, 0.002, 3e-5),  # per key: 1,000 in about half a second
}
PRIORS: dict[str, dict[str, Params]] = {
    # On AWS a batch's keys are deleted a request each, 64 at once: on 20 December one process
    # deleted 950 keys a second so, each answered in 0.06 s at the median. (S3's DeleteObjects,
    # which undelete and other S3 servers are sent, took 1.55 s for 250 or 1,000 keys with their
    # ETags: guessed at 0.05 s, the first units split their batches into requests of 77 keys.)
    "s3": {**_OBJECT, "d": Params(0.06, 1 / 950, 0.002, 3e-5)},
    "gs": _OBJECT,
    "az": _OBJECT,
    "file": {
        "r": Params(0.0005, 1 / 1e9, 0.0002, 1 / 4e9),
        "w": Params(0.002, 1 / 5e8, 0.0003, 1 / 3e9),
        "c": Params(0.001, 1 / 1e9, 0.0002, 1 / 8e9),
        "m": Params(0.001, 0.0, 0.0002, 0.0),
        "u": Params(0.002, 1e-5, 0.0003, 1e-6),
        "d": Params(0.0002, 2e-5, 0.0001, 1e-5),
    },
    "other": {
        "r": Params(0.050, 1 / 30e6, 0.003, 1 / 1e9),
        "w": Params(0.060, 1 / 25e6, 0.003, 1 / 1e9),
        "c": Params(0.060, 1 / 25e6, 0.003, 1 / 1e9),
        "m": Params(0.050, 0.0, 0.003, 0.0),
        "u": Params(0.060, 5e-4, 0.003, 2e-5),
        "d": Params(0.060, 1e-3, 0.003, 3e-5),
    },
}
# rayferry map: a function of the user's, run on a file's bytes in the unit's thread, at the
# speed of a pure-Python one; and a Lambda function, a request that waits on its run.
PRIORS["fn"] = {**PRIORS["other"], "f": Params(0.001, 1 / 50e6, 0.001, 1 / 50e6)}
PRIORS["lambda"] = {**PRIORS["other"], "w": Params(0.200, 1 / 50e6, 0.0005, 0.0)}
MAP_OUT, MAP_HELD = 1.0, 3.0  # a map's bytes out, and held, per byte in, until units tell


def endpoint_kind(endpoint: str) -> str:
    scheme = endpoint.split("://", 1)[0]
    return scheme if scheme in PRIORS else "other"


def _fit(st: Stats, prior: Params, base: Params) -> Params:
    """Least squares on the decayed sums; the prior's slopes stand in when sizes barely vary."""
    n = st.n
    ms, mt, mc = st.s / n, st.t / n, st.c / n
    var = st.ss / n - ms * ms
    if n >= 3 and var > (0.1 * ms) ** 2 + 1.0:
        beta = (st.st / n - ms * mt) / var
        c1 = max((st.sc / n - ms * mc) / var, 0.0)
        # More bytes are not quicker: such a slope comes of times swayed more by the load than
        # by size. Parts of 2.4 GB files shrank from 33 to 29 MiB as more ran at once, the
        # later ones slower; their slope, cut to 0, made bytes free, and parts grew to 512 MiB
        # that one connection took 5 to 10 s to carry. Where by the store's own prior, `base`,
        # a request's wait is most of its time, as for small objects, bytes do take next to
        # nothing. Not by the prior learned since: its wait grows as more run at once.
        if beta <= 0:
            beta = prior.beta if base.beta * ms > base.a else 0.0
    else:
        beta, c1 = prior.beta, prior.c1
    a, c0 = mt - beta * ms, mc - c1 * ms
    if a < 0:  # all of the time is explained by size
        a, beta = 0.0, mt / ms if ms else beta
    if c0 < 0:
        c0, c1 = 0.0, mc / ms if ms else c1
    return Params(a, beta, c0, c1)


def _shrink(st: Stats | None, prior: Params, n0: float, base: Params | None = None) -> Params:
    if st is None or st.n < 1e-6:
        return prior
    fit = _fit(st, prior, base or prior)
    w = st.n / (st.n + n0)
    return Params(*(w * x + (1 - w) * y for x, y in
                    zip((fit.a, fit.beta, fit.c0, fit.c1),
                        (prior.a, prior.beta, prior.c0, prior.c1), strict=True)))


class Model:
    """Forgets by time, counted only when a key gets new data: a key that goes idle keeps
    what it learned, and when data comes again the time since weighs the old against it."""

    def __init__(self, half_life: float = HALF_LIFE, n0: float = 20.0) -> None:
        self.half_life, self.n0 = half_life, n0
        self.stats: dict[StatKey, Stats] = {}
        self.parents: dict[tuple[str, str], Stats] = {}
        self.last: dict[tuple[str, ...], float] = {}  # when each key last got data
        self.slow: dict[int, float] = {}  # per queue: unit time over what its ops predict
        self.maps: dict[tuple[str, int], tuple[float, float]] = {}  # map_ratios, learned
        self._cache: dict[StatKey, Params] = {}

    def update(self, stats: dict[StatKey, Stats], now: float) -> None:
        for key, st in stats.items():
            parent = (key[0], key[1])
            for k, acc in ((key, self.stats.setdefault(key, Stats())),
                           (parent, self.parents.setdefault(parent, Stats()))):
                acc.scale(0.5 ** ((now - self.last.get(k, now)) / self.half_life))
                acc.merge(st)
                self.last[k] = now
        self._cache.clear()

    def map_ratios(self, endpoint: str, queue: int) -> tuple[float, float]:
        """Of a map's function, per byte of a file it is given: the bytes it returns, and the
        bytes a thread holds at its peak, the file's among them. By queue: a function's own
        memory weighs more on small files."""
        return self.maps.get((endpoint, queue), (MAP_OUT, MAP_HELD))

    def mapped(self, endpoint: str, queue: int, given: int, made: int, held: float) -> None:
        """Learn map_ratios from a unit: the bytes given and returned, and what a thread held
        per byte given. More held is taken at once: too little ends in running out of memory."""
        if given <= 0:
            return
        if (endpoint, queue) not in self.maps:
            self.maps[endpoint, queue] = (made / given, max(held, 1.0))
            return
        out, most = self.maps[endpoint, queue]
        self.maps[endpoint, queue] = (out + 0.3 * (made / given - out),
                                      max(held if held > most else most + 0.3 * (held - most), 1.0))

    def unit_scale(self, queue: int) -> float:
        """How much longer than its ops predict a unit of this queue takes: threads waiting
        on each other, pacing and a wave's ragged end are time no per-op fit sees."""
        return self.slow.get(queue, 1.0)

    def unit_done(self, queue: int, unscaled: float, actual: float) -> None:
        """A tenth of the way toward actual/unscaled time, in log space. Toward a target, not
        by a ratio: units sent with the same old scale finish together, and each applying its
        whole surprise would overshoot."""
        if unscaled > 0 and actual > 0:
            scale = self.unit_scale(queue) ** 0.9 * (actual / unscaled) ** 0.1
            self.slow[queue] = min(max(scale, 0.5), 4.0)

    def params(self, endpoint: str, side: str, tkey: str) -> Params:
        key = (endpoint, side, tkey)
        if key not in self._cache:
            prior = PRIORS[endpoint_kind(endpoint)][side]
            parent = _shrink(self.parents.get((endpoint, side)), prior, self.n0)
            self._cache[key] = _shrink(self.stats.get(key), parent, self.n0, prior)
        return self._cache[key]

    def byte_time(self, endpoint: str, side: str, tkey: str) -> float:
        """Seconds a byte takes, to size parts moved through a node by: the slope, but no less
        than half of what a byte took on the mean. Parts grew from 30 to 40 MiB as fewer ran at
        once, all about as slow: their slope, just above none, sized a part of a 2.4 GB file at
        the most there is, 512 MiB, which one connection on a card shared with 400 others
        carried in 37 s, the end of a copy that had taken 28 s until then."""
        beta, st = self.params(endpoint, side, tkey).beta, self.stats.get((endpoint, side, tkey))
        return max(beta, 0.5 * st.t / st.s) if st is not None and st.s > 0 else beta

    def predict(self, endpoint: str, side: str, tkey: str, size: float) -> tuple[float, float]:
        p = self.params(endpoint, side, tkey)
        return p.time(size), p.cpu(size)

    def expected(self, key: StatKey, st: Stats) -> float:
        """Total seconds the model expects for the ops summarized in st."""
        p = self.params(*key)
        return st.n * p.a + st.s * p.beta

    def to_json(self, cap: float = 50.0) -> dict[str, list[dict[str, float | str]]]:
        """Profile for warm starts, capped at `cap` ops per key so new runs adapt quickly."""
        rows: list[dict[str, float | str]] = []
        for (endpoint, side, tkey), st in self.stats.items():
            scaled = Stats(**asdict(st))
            if scaled.n > cap:
                scaled.scale(cap / scaled.n)
            rows.append({"endpoint": endpoint, "side": side, "type": tkey, **asdict(scaled)})
        return {"stats": rows}

    def load_json(self, data: dict[str, list[dict[str, float | str]]]) -> None:
        for row in data.get("stats", []):
            key = (str(row["endpoint"]), str(row["side"]), str(row["type"]))
            st = Stats(**{f: float(row[f]) for f in ("n", "s", "t", "ss", "st", "c", "sc")})
            self.update({key: st}, time.monotonic())
