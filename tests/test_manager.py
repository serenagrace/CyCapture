import asyncio
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from cynthia.daemons.dman import DMan

from cycapture.manager import CapturePolicy, FreezeWatch


def test_capture_resume_marks_time_before_revealing_the_feed(monkeypatch):
    async def run():
        uns = SimpleNamespace(capture_suspended=True)

        async def request(*args, **kwargs):
            assert uns.capture_suspended
            return {"running": True}

        monkeypatch.setattr("cycapture.manager.time.time_ns", lambda: 12345)
        policy = CapturePolicy(SimpleNamespace(uns=uns, request=request), "capture")
        await policy.process_start()
        assert uns.capture_suspended
        assert not hasattr(uns, "capture_resumed_ns")
        await policy.process_started()
        assert not uns.capture_suspended
        assert uns.capture_resumed_ns == 12345

    asyncio.run(run())


def test_capture_feed_stays_suspended_if_host_cannot_save_resume(tmp_path, monkeypatch):
    process_control = pytest.importorskip("cynthia.daemons.process_control")
    process_state = pytest.importorskip("cynthia.daemons.process_state")

    async def run():
        state = process_state.ProcessState(tmp_path / "process-state.json")
        state.stopped.add("capture")
        state.save()
        uns = SimpleNamespace(capture_suspended=True)
        manager = SimpleNamespace(
            process_state=state,
            uns=uns,
            request=AsyncMock(return_value={"running": True}),
        )
        policy = CapturePolicy(manager, "UVCDaemon")
        manager.manager_policies = {"capture": policy}
        control = process_control.ProcessControl(manager)
        original_save = state.save

        def fail_save():
            raise OSError("disk unavailable")

        monkeypatch.setattr(state, "save", fail_save)
        with pytest.raises(OSError, match="disk unavailable"):
            await control.start("capture")
        assert uns.capture_suspended
        assert process_state.ProcessState(state.path).stopped == {"capture"}
        monkeypatch.setattr(state, "save", original_save)
        await control.start("capture")
        assert not uns.capture_suspended
        assert uns.capture_resumed_ns > 0
        assert not process_state.ProcessState(state.path).stopped

    asyncio.run(run())


def test_stopping_inactive_capture_sets_shared_suspension(tmp_path):
    process_control = pytest.importorskip("cynthia.daemons.process_control")
    process_state = pytest.importorskip("cynthia.daemons.process_state")

    async def run():
        class Guard:
            async def process_stream_guard(self):
                return False

        async def request(peer, operation, **arguments):
            if operation == "workload_status":
                return {"running": False}
            return {"suspended": True}

        state = process_state.ProcessState(tmp_path / "process-state.json")
        uns = SimpleNamespace(capture_suspended=False)
        manager = SimpleNamespace(
            process_state=state, uns=uns, request=AsyncMock(side_effect=request)
        )
        manager.manager_policies = {
            "capture": CapturePolicy(manager, "UVCDaemon"),
            "guard": Guard(),
        }
        await process_control.ProcessControl(manager).stop("capture")
        assert uns.capture_suspended
        assert process_state.ProcessState(state.path).stopped == {"capture"}

    asyncio.run(run())


def test_stalled_daemons_detects_stale_frames_and_heartbeat():
    dman = DMan.__new__(DMan)
    alive = Mock()
    alive.is_alive.return_value = True
    now = 1000.0
    dman.resources = {"cycapture.video": SimpleNamespace(last_time_ns=int(900e9))}
    heartbeat = type("Heartbeat", (), {"MONITOR_HEARTBEAT": True})()
    heartbeat.process = alive
    heartbeat.ns = SimpleNamespace(run=True, heartbeat=now)
    heartbeat.started_at = 0.0
    dman._DMan__running_daemons = {
        "UVCDaemon": SimpleNamespace(
            process=alive, ns=SimpleNamespace(run=True), started_at=0.0
        ),
        "HeartbeatWorker": heartbeat,
    }
    dman._DMan__loaded_daemons = {
        "UVCDaemon": type("Capture", (), {"MANAGER_POLICY": CapturePolicy})
    }
    assert dman.stalled_daemons(now) == ["UVCDaemon"]

    dman.resources["cycapture.video"].last_time_ns = int(999e9)
    heartbeat.ns.heartbeat = 900.0
    assert dman.stalled_daemons(now) == ["HeartbeatWorker"]


def _freeze_dman(frame_hash=7, scores=None):
    """A manager with a live capture daemon whose ring publishes `frame_hash`."""
    import time
    from unittest.mock import AsyncMock

    dman = DMan.__new__(DMan)
    alive = Mock()
    alive.is_alive.return_value = True
    dman._DMan__running_daemons = {
        "UVCDaemon": SimpleNamespace(process=alive, ns=SimpleNamespace(run=True))
    }
    dman.resources = {
        "cycapture.video": SimpleNamespace(
            last_hash=frame_hash, last_time_ns=time.time_ns()
        )
    }
    dman.uns = SimpleNamespace(ssim_scores=scores or [("home", 0.5)])
    dman.context = SimpleNamespace(config={"uvc.freeze_seconds": 120})
    dman._DMan__loaded_daemons = {
        "UVCDaemon": type(
            "Capture", (), {"MANAGER_POLICY": CapturePolicy, "AUTO_RESTART": True}
        )
    }
    dman._last_restart = {}
    dman._recovery_attempts = {}
    dman._healthy_since = {}
    dman._rowan_incidents = {}
    dman._rowan_snapshot = ()
    dman._contained = set()
    dman._intentional_stops = set()
    dman._shutting_down = False
    dman._needs_restart = set()
    dman.restart_daemon = AsyncMock(return_value=True)
    dman.notify = AsyncMock()
    return dman


def manager():
    return _freeze_dman()


def worker():
    process = Mock()
    process.is_alive.return_value = True
    process.terminate.side_effect = lambda: setattr(
        process.is_alive, "return_value", False
    )
    return SimpleNamespace(process=process, ns=SimpleNamespace(run=True))


def test_frozen_picture_resets_capture_and_notifies_with_backoff(monkeypatch):
    import asyncio
    import time

    dman = _freeze_dman()
    now = time.time()
    clock = SimpleNamespace(monotonic=lambda: clock.now, now=0)
    monkeypatch.setattr("cynthia.daemons.dman.time", clock)

    async def at(offset, frame_hash=None):
        clock.now = offset
        if frame_hash is not None:
            dman.resources["cycapture.video"].last_hash = frame_hash
        dman.resources["cycapture.video"].last_time_ns = int((now + offset) * 1e9)
        return await dman.manager_policies["UVCDaemon"].monitor(now + offset)

    async def run():
        assert await at(0) is None
        assert await at(119) is None
        assert await at(121) == "frozen"
        dman.restart_daemon.assert_awaited_once_with("UVCDaemon")
        assert "frozen" in dman.notify.await_args.args[0]
        # A reset card shows a few new pictures before freezing again
        assert await at(125, 8) is None
        assert await at(126, 7) is None
        assert await at(300) is None  # the second wait is doubled
        assert await at(367) == "frozen"
        assert dman.notify.await_count == 1
        assert await at(367 + 481) == "frozen"
        assert "still frozen after 3" in dman.notify.await_args.args[0]
        for i in range(5):
            result = await at(900 + i, 100 + i)
        assert result == "recovered"
        assert "moving again" in dman.notify.await_args.args[0]

    asyncio.run(run())
    assert dman.restart_daemon.await_count == 3


def test_freeze_ignores_no_signal_stale_frames_and_disabled_setting():
    import asyncio
    import time

    now = time.time()
    no_signal = _freeze_dman(scores=[("elgato_no_signal", 0.99)])
    stale = _freeze_dman()
    stale.resources["cycapture.video"].last_time_ns = int((now - 60) * 1e9)
    disabled = _freeze_dman()
    disabled.context.config["uvc.freeze_seconds"] = 0

    async def run():
        for dman in (no_signal, stale, disabled):
            for offset in (0, 200, 1000):
                if dman is not stale:
                    dman.resources["cycapture.video"].last_time_ns = int(
                        (now + offset) * 1e9
                    )
                assert (
                    await dman.manager_policies["UVCDaemon"].monitor(now + offset)
                    is None
                )
            dman.restart_daemon.assert_not_awaited()

    asyncio.run(run())


def test_frozen_capture_stops_after_bounded_repairs(monkeypatch):
    clock = SimpleNamespace(now=0, monotonic=lambda: clock.now)
    monkeypatch.setattr("cynthia.daemons.dman.time", clock)
    dman = manager()
    daemon = worker()
    dman.running_daemons["UVCDaemon"] = daemon
    dman.resources = {"cycapture.video": SimpleNamespace(last_hash=1, last_time_ns=0)}
    dman.uns = SimpleNamespace(ssim_scores=[("home", 0.5)])
    dman.context = SimpleNamespace(config={"uvc.freeze_seconds": 120})
    dman.restart_daemon = AsyncMock(return_value=True)
    dman.notify = AsyncMock()

    async def run():
        for clock.now in (1, 122, 363, 844, 1805):
            dman.resources["cycapture.video"].last_time_ns = int(clock.now * 1e9)
            await dman.manager_policies["UVCDaemon"].monitor(clock.now)
        assert dman.restart_daemon.await_count == 3
        assert dman.rowan_failures[0]["reason"] == "capture frozen"
        assert "UVCDaemon" not in dman.running_daemons
        assert "UVCDaemon" in dman._contained

    asyncio.run(run())


def test_frozen_capture_with_existing_incident_does_not_restart(monkeypatch):
    clock = SimpleNamespace(now=0, monotonic=lambda: clock.now)
    monkeypatch.setattr("cynthia.daemons.dman.time", clock)
    dman = manager()
    dman.running_daemons["UVCDaemon"] = worker()
    incident = {"daemon": "UVCDaemon", "reason": "capture frozen"}
    dman._rowan_incidents["UVCDaemon"] = incident

    async def run():
        for clock.now in (1, 122):
            dman.resources["cycapture.video"].last_time_ns = int(clock.now * 1e9)
            await dman.manager_policies["UVCDaemon"].monitor(clock.now)
        dman.restart_daemon.assert_not_awaited()
        dman.notify.assert_not_awaited()
        assert dman._rowan_incidents["UVCDaemon"] == incident
        assert "UVCDaemon" in dman._contained

    asyncio.run(run())
