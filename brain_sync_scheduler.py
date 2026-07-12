"""
brain_sync_scheduler.py — In-process auto-sync scheduler (dependency-free)
==========================================================================
Runs connector auto-sync on a timer INSIDE the FastAPI process. Ideal for a
locally-running backend: no Lambda, no EventBridge, no public URL, no exposed HTTP
endpoint — it calls sync_all_enabled() directly, in-process, on a background thread.

Uses only the Python standard library (threading) — nothing to pip install.

USAGE — add ONE line to your FastAPI startup (app/main.py):

    from brain_sync_scheduler import start_scheduler
    # ... after app = FastAPI(...) and routers are included ...
    start_scheduler()          # starts hourly auto-sync (configurable via env)

That's the whole integration. If you never call start_scheduler(), this module does
nothing — zero effect on the app (safe by default).

CONFIG (env vars, all optional):
  BRAIN_SYNC_ENABLED   = "true"/"false"  (default "true")  — master on/off
  BRAIN_SYNC_INTERVAL  = seconds between syncs (default 3600 = hourly)
  BRAIN_SYNC_INITIAL_DELAY = seconds to wait before the FIRST sync (default 120)
                             — lets the app finish starting before the first run
  BRAIN_SYNC_IN_RELOAD = "true"/"false" (default "false") — whether to run under
                             uvicorn --reload. Default false avoids double-syncs
                             during development (reload spawns a child process).

RELOAD / MULTI-WORKER SAFETY:
  uvicorn runs @app.on_event("startup") exactly ONCE — in the worker process. The
  file-watching reloader parent (used by --reload) never imports the app, so the
  scheduler starts once whether or not --reload is used. A module-level _started flag
  guards against accidental double-calls within a process.
  For MULTI-WORKER deployments (uvicorn --workers N), each worker would start its own
  scheduler → N duplicate syncs. In that case, run the scheduler in a single worker
  (a worker-index or lock-file guard), or use a scheduled external trigger instead.
"""

import os
import time
import logging
import threading

logger = logging.getLogger("brain_sync_scheduler")

_started = False          # guard: never start twice in one process
_stop_event = threading.Event()
_thread = None


def _env_bool(key: str, default: bool) -> bool:
    v = os.environ.get(key)
    if v is None:
        return default
    return v.strip().lower() in ("1", "true", "yes", "on")


def _should_start() -> tuple:
    """Decide whether to start. Returns (ok, reason).

    Only real control is BRAIN_SYNC_ENABLED. We do NOT try to detect --reload:
    uvicorn runs @app.on_event("startup") exactly ONCE, in the worker process (the
    file-watching reloader parent never imports the app), so the scheduler starts
    once regardless of --reload. The _started flag guards accidental double-calls.
    (For multi-worker deployments later, add a worker-index / lock-file guard.)"""
    if not _env_bool("BRAIN_SYNC_ENABLED", True):
        return False, "BRAIN_SYNC_ENABLED is false"
    return True, "ok"


def _run_loop(interval: int, initial_delay: int):
    """Background loop: wait initial_delay, then sync every `interval` seconds until
    stopped. Each run is fully guarded so an exception never kills the loop."""
    logger.info(f"[scheduler] started — first sync in {initial_delay}s, then every {interval}s")
    # initial delay (interruptible)
    if _stop_event.wait(timeout=initial_delay):
        return
    while not _stop_event.is_set():
        try:
            # import here (not at module load) so this module stays import-light and
            # doesn't create import cycles at app startup.
            import brain_sync
            result = brain_sync.sync_all_enabled()
            synced = result.get("count", 0)
            skipped = len(result.get("skipped", []))
            failed = len(result.get("failed", []))
            # Only announce when something ACTUALLY happened. Idle runs (everything
            # paused or unchanged) stay silent to avoid console noise. Detail still
            # goes to the logger for anyone who wants it.
            did_work = False
            for s in result.get("synced", []):
                if any(s.get(k) for k in ("added", "updated", "deleted")):
                    did_work = True
                    break
            if did_work or failed:
                print(f"   ✅ AutoSync: {synced} synced, {skipped} skipped, {failed} failed")
            logger.info(f"[scheduler] auto-sync: {synced} synced, {skipped} skipped, {failed} failed")
        except Exception as e:
            # never let a sync failure stop the scheduler
            print(f"   ⚠️  AutoSync error (scheduler continues): {e}")
            logger.error(f"[scheduler] auto-sync error (loop continues): {e}", exc_info=True)
        # wait for the next interval (interruptible by stop)
        if _stop_event.wait(timeout=interval):
            break
    logger.info("[scheduler] stopped")


def start_scheduler():
    """Start the in-process auto-sync scheduler. Idempotent + safe to call once at
    FastAPI startup. Honors BRAIN_SYNC_ENABLED / INTERVAL / INITIAL_DELAY env vars."""
    global _started, _thread
    if _started:
        print("   AutoSync scheduler: already running — ignoring duplicate start")
        return
    ok, reason = _should_start()
    if not ok:
        print(f"   ⏸️  AutoSync scheduler NOT started: {reason}")
        return

    interval = int(os.environ.get("BRAIN_SYNC_INTERVAL", "3600"))
    initial_delay = int(os.environ.get("BRAIN_SYNC_INITIAL_DELAY", "120"))

    _stop_event.clear()
    _thread = threading.Thread(
        target=_run_loop, args=(interval, initial_delay),
        name="brain-sync-scheduler", daemon=True,   # daemon → won't block shutdown
    )
    _thread.start()
    _started = True
    print(f"✅ AutoSync scheduler started (every {interval}s, first run in {initial_delay}s)")


def stop_scheduler():
    """Stop the scheduler (e.g. on app shutdown). Safe to call even if not started."""
    global _started
    _stop_event.set()
    _started = False
    logger.info("[scheduler] stop requested")


def scheduler_status() -> dict:
    """Introspection for a health/status endpoint if desired."""
    return {
        "running": _started and _thread is not None and _thread.is_alive(),
        "enabled_env": _env_bool("BRAIN_SYNC_ENABLED", True),
        "interval_seconds": int(os.environ.get("BRAIN_SYNC_INTERVAL", "3600")),
    }
