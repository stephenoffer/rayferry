import pytest

from rayferry.meta import Stats
from rayferry.model import PRIORS, Model

KEY = ("s3://b", "r", "binary||")


def fitted(a: float, bandwidth: float, sizes: range) -> Stats:
    st = Stats()
    for s in sizes:
        st.add(s, a + s / bandwidth, 0.001 + s / 2e9)
    return st


def test_recovers_latency_and_bandwidth() -> None:
    m = Model(n0=1.0)
    m.update({KEY: fitted(0.02, 50e6, range(0, 200_000_000, 1_000_000))}, 0.0)
    p = m.params(*KEY)
    assert p.a == pytest.approx(0.02, abs=0.003)
    assert 1 / p.beta == pytest.approx(50e6, rel=0.05)
    assert p.c1 == pytest.approx(1 / 2e9, rel=0.05)


def test_unseen_type_borrows_from_its_endpoint() -> None:
    m = Model(n0=1.0)
    m.update({KEY: fitted(0.02, 50e6, range(0, 200_000_000, 1_000_000))}, 0.0)
    other = m.params("s3://b", "r", "image||")
    assert other.time(10_000_000) == pytest.approx(m.params(*KEY).time(10_000_000), rel=0.05)


def test_unknown_endpoint_uses_prior() -> None:
    m = Model()
    assert m.params("s3://x", "w", "") == PRIORS["s3"]["w"]
    assert m.params("hdfs://nn", "r", "") == PRIORS["other"]["r"]


def test_equal_sizes_keep_the_prior_slope() -> None:
    m = Model(n0=1.0)
    st = Stats()
    for _ in range(100):
        st.add(4096, 0.01, 0.0005)
    m.update({KEY: st}, 0.0)
    p = m.params(*KEY)
    assert p.time(4096) == pytest.approx(0.01, rel=0.05)
    assert p.beta == pytest.approx(PRIORS["s3"]["r"].beta, rel=0.05)


def test_a_slope_swayed_by_the_load_keeps_the_prior_slope() -> None:
    """Parts shrank from 33 to 29 MiB as more ran at once, the later ones slower: fitted, their
    time fell with size, and cut to no slope at all, bytes were free."""
    m = Model(n0=1.0)
    st = Stats()
    for i in range(100):
        size = (40 - 16 * i / 100) * 2**20  # spread enough to fit a slope to
        st.add(size, 0.5 + 0.3 * i / 100, 0.001)
    m.update({KEY: st}, 0.0)
    p = m.params(*KEY)
    assert p.beta == pytest.approx(PRIORS["s3"]["r"].beta, rel=0.05)
    assert p.time(32 * 2**20) == pytest.approx(0.65, rel=0.05)  # what they took, on the mean


def test_parts_are_sized_by_no_less_than_half_the_mean_time_a_byte() -> None:
    """Parts grew from 24 to 40 MiB as fewer ran at once, all about as slow: their slope was
    just above none, and the next part was the largest there is, 512 MiB."""
    m = Model(n0=1.0)
    st = Stats()
    for i in range(100):
        size = (24 + 16 * i / 100) * 2**20
        st.add(size, 0.65 + 0.001 * i / 100, 0.001)
    m.update({KEY: st}, 0.0)
    assert m.params(*KEY).beta < 0.1 * 0.65 / (32 * 2**20)  # the fit
    assert m.byte_time(*KEY) == pytest.approx(0.5 * 0.65 / (32 * 2**20), rel=0.05)
    m.update({KEY: fitted(0.02, 50e6, range(0, 200_000_000, 1_000_000))}, 1e6)  # much later
    assert m.byte_time(*KEY) == pytest.approx(m.params(*KEY).beta)  # a true slope stands


def test_old_data_fades_with_time() -> None:
    """The model is the last half minute or so: how an endpoint behaves under today's load,
    however many or few ops that took."""
    m = Model(half_life=30.0, n0=1.0)
    m.update({KEY: fitted(0.5, 50e6, range(0, 100_000_000, 1_000_000))}, 0.0)
    m.update({KEY: fitted(0.02, 50e6, range(0, 100_000_000, 1_000_000))}, 300.0)
    assert m.params(*KEY).a == pytest.approx(0.02, abs=0.01)


def test_data_from_the_same_moment_counts_in_full() -> None:
    m = Model(half_life=30.0, n0=1.0)
    m.update({KEY: fitted(0.5, 50e6, range(0, 100_000_000, 1_000_000))}, 10.0)
    m.update({KEY: fitted(0.02, 50e6, range(0, 100_000_000, 1_000_000))}, 10.0)
    assert m.params(*KEY).a == pytest.approx(0.26, abs=0.02)


def test_an_idle_key_keeps_what_it_learned() -> None:
    """Nothing decays between updates: big files that come back after a quiet spell start
    from what the run learned, not from the prior."""
    m = Model(half_life=30.0, n0=1.0)
    m.update({KEY: fitted(0.02, 50e6, range(0, 200_000_000, 1_000_000))}, 0.0)
    m.update({("s3://b", "r", "image||"): fitted(0.02, 10e6, range(0, 10_000_000, 1_000_000))},
             600.0)  # a sibling, much slower, renews the parent KEY would fall back to
    assert 1 / m.params(*KEY).beta == pytest.approx(50e6, rel=0.05)


def test_profile_round_trip() -> None:
    m = Model(n0=1.0)
    m.update({KEY: fitted(0.02, 50e6, range(0, 200_000_000, 1_000_000))}, 0.0)
    warm = Model(n0=1.0)
    warm.load_json(m.to_json())
    assert warm.params(*KEY).time(1e8) == pytest.approx(m.params(*KEY).time(1e8), rel=0.01)
    assert warm.stats[KEY].n <= 50.0  # capped so a new run adapts quickly


def test_units_learn_how_much_longer_they_take_than_their_ops_predict() -> None:
    """Units of small files took 1.26-1.34x their predicted time on one node, so their demand
    was overstated by as much, and no estimate could grow."""
    m = Model()
    for _ in range(80):
        m.unit_done(0, 5.0, 6.5)  # 5 s by its ops, 6.5 s in fact
    assert m.unit_scale(0) == pytest.approx(1.3, rel=0.02)
    assert m.unit_scale(4) == 1.0  # per queue
    for _ in range(200):
        m.unit_done(0, 1.0, 1000.0)
    assert m.unit_scale(0) == 4.0  # bounded: a few stalled units cannot freeze a queue


def test_units_finishing_together_do_not_overshoot_the_scale() -> None:
    """21 copy units sent at once on a prior ten times too fast finished together, each 3.5x
    over. Applied as ratios, each one's whole surprise compounded the last; toward a target,
    the scale approaches 3.5 from below."""
    m = Model()
    for _ in range(21):
        m.unit_done(3, 5.0, 17.5)
    assert 3.0 < m.unit_scale(3) <= 3.5
