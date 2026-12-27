# Small desktop fixes: sign-in port and mode bar shortcuts (2026-12-26)

**Status: done. Item 2 is in sporely PR 143 and item 1 in sporely PR 144; the
owner tried the busy-port message and a sign-in on 2026-12-26.** Two independent fixes, one commit each. No owner decision needed. No schema, sync or server change.

## 1. The sign-in message about a busy port

**Now.** Sign-in listens on the fixed port 8765 (the address is registered as
the redirect, so it cannot simply change). When the port is taken,
`utils/sporely_cloud_auth.py` says "Close any other Sporely window and try
again", although any program can hold it.

**Also found, by reading the code:**
- The check opens and closes the port, and the real listener binds it only
  after the browser has been opened (`LoopbackCallbackServer` binds in
  `wait_for_callback`, although the comment says otherwise). A port taken in
  between gives a raw "Could not bind callback server" after the browser is
  already open.
- The check and `HTTPServer` both set `SO_REUSEADDR`. On Windows that option
  allows binding a port another program is using, so the check probably never
  finds a busy port there and the answer can go to the other program. **Not
  tested on Windows.**

**Change.**
- Bind the listener once, before the browser opens, and keep it until the
  callback. This replaces the separate check for this flow
  (`loopback_port_is_free` goes if nothing else uses it).
- On Windows use `SO_EXCLUSIVEADDRUSE` instead of address reuse.
- Say what is true, in the app's languages: *"Sign-in needs port 8765 on this
  computer, and another program is using it. If another Sporely sign-in is
  waiting, finish or cancel it. Otherwise close the program that uses the
  port, or restart the computer, and try again."*
- The iNaturalist sign-in uses the same listener: keep its behaviour, and
  check that its message is not misleading either.

**Done when** tests with a real occupied port show the message and that no
browser was opened; the port is free again after success, cancel, timeout and
a browser that does not open; the state and PKCE tests
(`test_security_oauth_loopback_state.py`) pass unchanged; the occupied-port
test also passes on a GitHub Windows runner. This touches sign-in, so it gets
a Codex review and the owner tries one sign-in.

## 2. Shortcuts drawn against the names on Windows and Linux

**Now.** `ui/mode_bar.py` writes `f"{name}  {alt_label}{key}"`. With "⌥" that
reads "View  ⌥O"; with "Alt" it reads "View  AltO". The camera import tooltip
has the same fault ("AltC").

**Change.** Take the text from Qt, as the Edit button's tooltip already does:
`QKeySequence(Qt.ALT | key).toString(QKeySequence.NativeText)` gives "⌥O" on
macOS and "Alt+O" elsewhere. The hidden tab texts in `ui/main_window.py`
(`"Observations ({alt}O)"`) use the same helper, or lose the shortcut if
nothing shows them. `_ALT_LABEL` then goes. The keys themselves do not change.

**Done when** `test_mode_bar.py` checks both forms, and screenshots of the mode
bar with the Windows text show no clipping in English, Norwegian and German at
the smallest window width. The macOS picture is unchanged.
