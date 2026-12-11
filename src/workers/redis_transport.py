import threading
from time import monotonic
from typing import Protocol
from weakref import WeakSet

from kombu.transport import redis as kombu_redis  # type: ignore[import-untyped]
from redis.exceptions import ConnectionError, TimeoutError


class ReconnectObserverProtocol(Protocol):
    def note_reconnect_error(self) -> None: ...


_OBSERVER_LOCK = threading.Lock()
_RECONNECT_OBSERVERS: dict[str, WeakSet[ReconnectObserverProtocol]] = {}


def register_reconnect_observer(prefix: str, observer: ReconnectObserverProtocol) -> None:
    with _OBSERVER_LOCK:
        observers = _RECONNECT_OBSERVERS.setdefault(prefix, WeakSet())
        observers.add(observer)


def _notify_reconnect_observers(prefix: str) -> None:
    with _OBSERVER_LOCK:
        observers = list(_RECONNECT_OBSERVERS.get(prefix, ()))
    for observer in observers:
        try:
            observer.note_reconnect_error()
        except Exception:
            pass


class Channel(kombu_redis.Channel):
    _brpop_deadline: float | None = None

    def _record_reconnect_error(self) -> None:
        prefix = str(getattr(self, "global_keyprefix", "") or "")
        _notify_reconnect_observers(prefix)

    def _brpop_start(self, timeout=None):
        self._brpop_deadline = None
        super()._brpop_start(timeout=timeout)
        if self._in_poll:
            blocking_timeout = self.brpop_timeout if timeout is None else timeout
            self._brpop_deadline = monotonic() + (blocking_timeout or 0) + self.socket_timeout

    def _brpop_read(self, **options):
        try:
            return super()._brpop_read(**options)
        except ConnectionError, TimeoutError:
            self._record_reconnect_error()
            raise
        finally:
            self._brpop_deadline = None

    def check_brpop_deadline(self):
        if self._in_poll and self._brpop_deadline is not None and monotonic() >= self._brpop_deadline:
            if self._in_poll.can_read(timeout=0):
                return
            self._brpop_deadline = None
            self._in_poll.disconnect()
            self._record_reconnect_error()
            raise ConnectionError("Redis BRPOP response deadline exceeded")


class MultiChannelPoller(kombu_redis.MultiChannelPoller):
    def _register_BRPOP(self, channel):
        channel.check_brpop_deadline()
        return super()._register_BRPOP(channel)


class Transport(kombu_redis.Transport):
    Channel = Channel

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.cycle.poller.close()
        self.cycle = MultiChannelPoller()
