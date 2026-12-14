"""Throwaway CI diagnostics for the native abort (not for merging)."""
import os, sys, threading, time
import pytest

LOG = open("/tmp/dl.log", "a", buffering=1)
MODE = os.environ.get("DIAG_MODE", "log")


def _install():
    import shiboken6
    from PySide6.QtCore import QObject

    original = QObject.deleteLater

    def deleteLater(self):  # noqa: N802
        try:
            parent = self.parent()
            LOG.write(
                f"deleteLater {type(self).__module__}.{type(self).__name__} owned_by_python={shiboken6.ownedByPython(self)} "
                f"parent={type(parent).__name__ if parent is not None else None} "
                f"thread={threading.current_thread().name}\n"
            )
        except Exception as exc:  # pragma: no cover
            LOG.write(f"deleteLater ? {exc!r}\n")
        return original(self)

    QObject.deleteLater = deleteLater


_install()


@pytest.hookimpl(tryfirst=True)
def pytest_runtest_setup(item):
    LOG.write(f"=== setup {item.nodeid}\n")


@pytest.hookimpl(wrapper=True, tryfirst=True)
def pytest_runtest_teardown(item):
    LOG.write(f"=== teardown {item.nodeid}\n")
    if MODE == "wait_loaders":
        window = item.funcargs.get("window")
        strip = getattr(window, "measure_gallery", None)
        if strip is not None:
            from PySide6.QtWidgets import QApplication
            deadline = time.monotonic() + 5
            while getattr(strip, "_observation_loaders", None) and time.monotonic() < deadline:
                QApplication.processEvents()
                time.sleep(0.01)
            for _ in range(5):
                QApplication.processEvents()
            LOG.write(f"waited loaders, left={len(getattr(strip, '_observation_loaders', ()))}\n")
    result = yield
    LOG.write(f"=== teardown done {item.nodeid}\n")
    return result


# --- GC on non-main threads -------------------------------------------------
import collections as _collections
import gc as _gc

_GC_EVENTS = []
_DEFERRED = []


def _gc_callback(phase, info):
    if threading.current_thread() is threading.main_thread():
        return
    if phase == "start":
        if MODE == "defer_offmain_gc":
            _gc.set_debug(_gc.DEBUG_SAVEALL)
        return
    qt = _collections.Counter()
    if MODE == "defer_offmain_gc":
        import shiboken6
        for obj in _gc.garbage:
            if isinstance(obj, shiboken6.Shiboken.Object):
                qt[type(obj).__name__] += 1
        _DEFERRED.append(list(_gc.garbage))
        _gc.garbage.clear()
        _gc.set_debug(0)
    LOG.write(
        f"offmain-gc thread={threading.current_thread().name} gen={info['generation']} "
        f"collected={info['collected']} qt={dict(qt)}\n"
    )


if MODE in ("log_offmain_gc", "defer_offmain_gc"):
    _gc.callbacks.append(_gc_callback)


@pytest.hookimpl(trylast=True)
def pytest_runtest_logfinish(nodeid, location):
    # Free deferred garbage on the main thread.
    _DEFERRED.clear()
