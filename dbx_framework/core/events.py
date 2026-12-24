"""Events a plugin may listen to. A handler observes and reports; it cannot change the data or stop the job."""
from types import MappingProxyType

from dbx_framework.observability import log


LOAD_FINISHED = "load_finished"
FILE_GENERATED = "file_generated"
DELIVERY_SENT = "delivery_sent"
DELIVERY_FAILED = "delivery_failed"
CHECK_FAILED = "check_failed"
EVENTS = (LOAD_FINISHED, FILE_GENERATED, DELIVERY_SENT, DELIVERY_FAILED, CHECK_FAILED)


class Events:
    def __init__(self):
        self._handlers = {event: [] for event in EVENTS}

    def _known(self, event):
        if event not in self._handlers:
            raise ValueError(f"Unknown event {event!r}, expected one of {', '.join(EVENTS)}")
        return self._handlers[event]

    def on(self, event, handler):
        """Call handler(details) on every event; details is a read-only mapping."""
        self._known(event).append(handler)

    def emit(self, event, **details):
        """Call the handlers in the order they were added. A failing handler is logged and skipped: a broken
        notification must not turn a delivered file into a failed run that sends it again."""
        for handler in self._known(event):
            try:
                handler(MappingProxyType(details))
            except Exception as exc:  # noqa: BLE001 - see above
                log(f"Handler {getattr(handler, '__qualname__', handler)} of {event} failed: "
                    f"{type(exc).__name__}: {exc}")
