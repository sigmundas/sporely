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
