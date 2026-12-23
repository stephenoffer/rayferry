"""Made-up histories of a copy or a move: files change while it runs, results get lost, tasks
run twice, the driver dies and starts again. The scan, the planner, the state file and the worker
are the real ones, on real folders. What to expect is worked out apart from them, from a note of
what the user last wrote: no step may lose that, and a run left in peace must bring it across."""

import os
import tempfile
from collections.abc import Callable, Iterator
from dataclasses import replace
from pathlib import Path
from typing import Any, cast

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from rayferry import packer, plan, scan, worker
from rayferry.backends import open_backend
from rayferry.backends.base import MiB
from rayferry.backends.posixfs import Posix
from rayferry.ledger import Ledger
from rayferry.meta import Op, OpKind, OpResult, Spec, Unit
from rayferry.plan import Plan, make_route
from rayferry.scan import ScanConfig, Work, from_table, scan_task, starts
from rayferry.state import State

NAMES = ("a", "d/b", "d/e/c")
SIZES = (0, 8, 2 * MiB + 8)  # the last takes two parts
PAST = 1_700_000_000 * 10**9  # ns
Content = tuple[int, int]  # which write it was, and its size: that number again and again
Pick = Callable[[list[Any]], Any]


@pytest.fixture(scope="module", autouse=True)
def large_from_one_mib() -> Iterator[None]:
    """Files of 2 MiB are split up as those of 256 MiB are."""
    with pytest.MonkeyPatch.context() as patch:
        for module in (packer, plan, scan, worker):
            patch.setattr(module, "LIMITS", (4, 64, 1024, MiB))
        patch.setattr(plan, "COPY_WHOLE", MiB)
        yield


def peek(path: Path) -> Content | str | None:
    """What a file holds, from a look at every part of it; "torn" if those do not agree."""
    try:
        with open(path, "rb") as f:
            size = os.fstat(f.fileno()).st_size
            if not size:
                return 0, 0
            seen = {os.pread(f.fileno(), 8, at) for at in (*range(0, size, MiB), size - 8)}
    except FileNotFoundError:
        return None
    return (int(seen.pop()), size) if len(seen) == 1 and seen != {bytes(8)} else "torn"


class World:
    def __init__(self, root: Path, move: bool, how: str, verify: bool = True) -> None:
        self.root, self.move, self.how, self.verify = root, move, how, verify
        self.src, self.dst = root / "src", root / "dst"
        self.src.mkdir()
        self.dst.mkdir()
        self.latest: dict[str, Content | None] = {}  # None: the user deleted it
        self.written: dict[str, set[Content]] = {rel: set() for rel in NAMES}
        self.writes, self.clock = 0, 0.0
        self.lost: list[list[Op]] = []  # units given up that may still be running somewhere
        self.smooth = True  # nothing was lost so far
        self.begin()

    # -- the user ----------------------------------------------------------------------------

    def write(self, rel: str, size: int, in_place: bool = True) -> None:
        self.writes += 1
        path = self.src / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        target = path if in_place else path.with_name("new")
        target.write_bytes(b"%08d" % self.writes * (size // 8))
        when = PAST + self.writes * 10 * 10**9
        os.utime(target, ns=(when, when))  # ten seconds after the write before
        os.replace(target, path)
        self.latest[rel] = content = (self.writes if size else 0, size)
        self.written[rel].add(content)

    def remove(self, rel: str) -> None:
        (self.src / rel).unlink()
        self.latest[rel] = None

    # -- the run, as the driver goes about it ------------------------------------------------

    def begin(self) -> None:
        specs = self.specs = Spec(str(self.src)), Spec(str(self.dst))
        src, dst = map(open_backend, specs)
        self.state = State(Spec(str(self.root / "state")), str(self.src), str(self.dst),
                           {"move": self.move})
        route = make_route(src, dst, self.move, "always" if self.how == "copied" else "never")
        assert route.rename is self.move
        self.route = route if self.how == "renamed" else replace(
            route, rename=False, copy=self.how == "copied", copy_bytes=self.how == "copied")
        self.ledger = Ledger(self.state)
        self.plan = Plan(self.route, src, self.state, self.ledger, self.move, self.verify)
        self.cfg = ScanConfig("if-different", self.state.start, resumed=self.state.resumed,
                              move=self.move, dst_dirs=True)
        self.todo: list[Work] = starts(src, self.cfg)
        self.claimed = False
        self.flying: list[tuple[list[Op], list[OpResult]]] = []

    def look(self) -> None:
        table, info = cast(Any, scan_task)._function(*self.specs, self.todo.pop(), self.cfg)
        self.todo += info.work
        self.ledger.scanned(info)
        self.plan.add(info.large, count=False)
        self.plan.add(from_table(table), count=False)

    def take(self, pick: Pick) -> list[Op]:
        queues = self.plan.queues
        self.plan.open_uploads(8)
        self.plan.flush_deletes(2, final=not self.todo and not self.flying)
        if not self.todo and not self.claimed:
            self.claimed = True
            self.plan.finish_earlier(2)
        ready: list[Any] = [q for q, n in enumerate(queues.count) if n]
        ready += ["meta"] * bool(queues.meta) + ["parts"] * bool(queues.largest())
        if not ready:
            return []
        if (kind := pick(ready)) == "meta":
            return [queues.meta.popleft()]
        if kind != "parts":
            return queues.take(kind, 1)
        large = queues.largest()
        assert large is not None
        number, start, end = large.carve(MiB, self.route.caps)
        queues.reheap(large.meta.rel)
        return [Op(OpKind.COPY_PART if self.route.copy else OpKind.PART, large.meta, start, end,
                   number, large.upload_id)]

    def execute(self, ops: list[Op]) -> list[OpResult]:
        unit = Unit(0, 0, ops, 1, *self.specs, self.verify, no_clobber=False,
                    ops_rate=float("inf"), predicted=1.0, move=self.move)
        return cast(Any, worker.run_unit)._function(unit, None).results

    def send(self, pick: Pick) -> None:
        if ops := self.take(pick):
            self.flying.append((ops, self.execute(ops)))
        elif not self.flying and not self.todo:
            self.end()

    def report(self, pick: Pick) -> None:
        ops, results = self.flying.pop(pick([*range(len(self.flying))]))
        for r in results:
            self.plan.outcome(ops[r.index], r)

    def lose(self, pick: Pick) -> None:
        """The node is gone after the unit's work was done, but before anyone heard of it."""
        ops, _ = self.flying.pop(pick([*range(len(self.flying))]))
        self.lost.append(ops)
        self.smooth = False
        self.plan.unit_failed(ops, "its node died", lost=True)

    def echo(self, pick: Pick) -> None:
        """Or it was not gone, and the unit does its work again, late."""
        self.execute(pick(self.lost))

    def flush(self) -> None:
        self.clock += 10
        self.state.flush(self.clock)

    def crash(self) -> None:
        self.lost += [ops for ops, _ in self.flying]
        self.smooth = False
        self.begin()

    def stop(self) -> None:
        """Ctrl-C: what runs is left behind, and the state is saved."""
        self.state.finish({}, complete=False)
        self.crash()

    def end(self) -> None:
        """Every planned file has one end: copied, or taken off the plan and reported."""
        ledger = self.ledger
        assert self.plan.empty() and ledger.planned_files == ledger.done_files
        assert ledger.planned_bytes == ledger.done_bytes + ledger.resumed_bytes
        self.ended = self.state
        self.state.finish({}, complete=True)
        self.begin()

    # -- what must hold ----------------------------------------------------------------------

    def check(self) -> None:
        for rel, content in self.latest.items():
            here, there = peek(self.src / rel), peek(self.dst / rel)
            assert content is None or content in (here, there), f"{rel}: {content} is lost"
            assert there is None or there in self.written[rel], f"{rel}: nobody wrote {there}"

    def complete(self) -> None:
        """Go on to the end of this run with nothing more going wrong."""
        state = self.state
        while self.state is state:
            if self.todo:
                self.look()
            self.send(lambda ready: ready[0])
            while self.flying:
                self.report(lambda ready: ready[0])
            self.check()

    def settle(self) -> None:
        """Whatever came before, one quiet run brings everything across, and a move deletes
        only what is there."""
        self.complete()  # of files that changed after they were listed, it has older versions
        self.complete()
        for rel, content in self.latest.items():
            here, there = peek(self.src / rel), peek(self.dst / rel)
            if content is not None:
                assert there == content
            if not self.move or (here is not None and not self.smooth):
                assert here == content  # a run that was cut off may leave sources, never take them
            else:
                assert here is None
        assert self.ended.uploads == {} and self.ended.aborts == {} and self.ended.deletes == {}
        if self.smooth:
            files = {str(p.relative_to(self.dst)) for p in self.dst.rglob("*") if p.is_file()}
            assert files <= set(NAMES)  # no temporary file is left


@settings(max_examples=100, deadline=None,
          suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large])
@given(st.data(), st.booleans(), st.sampled_from([
    (False, "streamed"), (False, "copied"), (True, "streamed"), (True, "copied"),
    (True, "renamed")]))
def test_no_history_loses_what_the_user_wrote(data: st.DataObject, verify: bool,
                                              mode: tuple[bool, str]) -> None:
    def pick(options: list[Any]) -> Any:
        return data.draw(st.sampled_from(options))

    with tempfile.TemporaryDirectory() as folder:
        world = World(Path(folder), *mode, verify)
        for rel in NAMES:
            world.write(rel, pick([*SIZES]))
        for _ in range(data.draw(st.integers(0, 60))):
            present = [rel for rel in NAMES if (world.src / rel).exists()]
            event = pick(["send"] * 6 + ["look"] * 4 * bool(world.todo)
                         + ["report"] * 6 * bool(world.flying) + ["lose"] * bool(world.flying)
                         + ["echo"] * bool(world.lost) + ["write", "write", "flush", "flush",
                         "crash", "stop"] + ["remove"] * bool(present))
            if event == "write":
                world.write(pick([*NAMES]), pick([*SIZES]), pick([True, False]))
            elif event == "remove":
                world.remove(pick(present))
            elif event in ("send", "report", "lose", "echo"):
                getattr(world, event)(pick)
            else:
                getattr(world, event)()
            world.check()
        world.settle()


@pytest.mark.parametrize("size", [0, 8])
def test_a_unit_given_up_that_writes_late_does_not_undo_a_move(tmp_path: Path,
                                                               size: int) -> None:
    """Found by the test above. A unit given up for lost wrote an old version over the newer
    copy, after the move had deleted the newer version's source. An empty file is not read, so
    nothing at all checked that its source was still the version it copied."""
    def first(options: list[Any]) -> Any:
        return options[0]

    world = World(tmp_path, move=True, how="streamed", verify=False)
    world.write("a", size)
    world.look()
    world.send(first)
    world.lose(first)  # its node seems to have died, and it is sent again later
    world.write("a", 16)
    world.crash()  # a new run: it copies the newer version, and will delete its source
    world.look()
    world.send(first)
    world.report(first)
    world.echo(first)  # the first unit had not died after all
    world.check()
    world.settle()
    assert peek(world.dst / "a") == (2, 16)


@pytest.mark.parametrize("careful", [True, False])
def test_a_careless_delete_would_be_noticed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                            careful: bool) -> None:
    """The check itself: with deletes that ignore the version, it says that a file is lost."""
    if not careful:
        delete = Posix.delete
        monkeypatch.setattr(Posix, "delete", lambda self, old: delete(self, dict.fromkeys(old)))

    def first(options: list[Any]) -> Any:
        return options[0]

    world = World(tmp_path, move=True, how="streamed")
    world.write("a", 8)
    while world.todo:
        world.look()
    world.send(first)
    world.report(first)
    assert peek(world.dst / "a") == (1, 8)
    world.write("a", 8)  # after its copy, and before its delete
    world.send(first)
    if careful:
        world.check()
        world.report(first)
        world.settle()
        assert peek(world.dst / "a") == (2, 8)
    else:
        with pytest.raises(AssertionError, match="is lost"):
            world.check()
