from queue import Empty
from ssl import CERT_REQUIRED
from unittest.mock import Mock, patch

import pytest
from celery import Celery  # type: ignore[import-untyped]
from kombu.asynchronous import Hub  # type: ignore[import-untyped]
from kombu.transport import redis as kombu_redis  # type: ignore[import-untyped]
from redis.exceptions import ConnectionError, TimeoutError

from settings import CelerySettings
from workers.app_factory import create_celery_app
from workers.redis_transport import Channel, MultiChannelPoller, Transport


@pytest.fixture
def channel():
    app = create_celery_app(CelerySettings(_env_file=None, REDIS_PASSWORD="test-only"), 30, task_packages=())
    with patch("redis.Redis.ping", return_value=True), app.connection_for_read() as connection:
        channel = connection.channel()
        channel._active_queues = {"runtime_probe"}
        channel._update_queue_cycle()
        channel.__dict__["client"] = Mock()
        channel.client.connection.can_read.return_value = False
        channel.qos.restore_visible = Mock()
        try:
            yield channel
        finally:
            channel._in_poll = None
    app.close()


@pytest.mark.parametrize("timeout,expected", [(None, 106), (4, 109), (0, 105)])
def test_pending_command_has_monotonic_deadline(channel, timeout, expected):
    with patch("workers.redis_transport.monotonic", return_value=100):
        channel._brpop_start(timeout=timeout)
    assert channel._brpop_deadline == expected
    assert channel._in_poll is channel.client.connection
    assert channel.client.connection.send_command.call_args.args[0] == "BRPOP"
    with patch("workers.redis_transport.monotonic", return_value=expected - 0.001):
        channel.check_brpop_deadline()
    channel.client.connection.disconnect.assert_not_called()
    with patch("workers.redis_transport.monotonic", return_value=expected):
        with pytest.raises(ConnectionError, match="BRPOP response deadline exceeded"):
            channel.check_brpop_deadline()
    channel.client.connection.can_read.assert_called_once_with(timeout=0)
    channel.client.connection.disconnect.assert_called_once_with()
    assert channel._brpop_deadline is None


def test_no_deadline_without_an_active_queue(channel):
    channel._active_queues.clear()
    channel._update_queue_cycle()
    channel._brpop_start()
    assert channel._brpop_deadline is None
    channel.client.connection.send_command.assert_not_called()


@pytest.mark.parametrize("outcome", [None, ConnectionError("closed"), TimeoutError("read timed out")])
def test_response_or_read_failure_clears_deadline(channel, outcome):
    channel._brpop_start()
    channel.client.parse_response.side_effect = [outcome]
    with pytest.raises((Empty, ConnectionError, TimeoutError)):
        channel._brpop_read()
    assert channel._brpop_deadline is None
    assert channel._in_poll is None


def test_ready_response_is_read_instead_of_disconnected_after_scheduler_delay(channel):
    channel._brpop_deadline = 100
    channel._in_poll = channel.client.connection
    channel.client.connection.can_read.return_value = True
    with patch("workers.redis_transport.monotonic", return_value=200):
        channel.check_brpop_deadline()
    channel.client.connection.disconnect.assert_not_called()
    channel.client.parse_response.return_value = None
    with pytest.raises(Empty):
        channel._brpop_read()
    assert channel._brpop_deadline is None


def test_previous_disconnect_does_not_expire_new_connection(channel):
    channel._brpop_deadline = 100
    channel._in_poll = None
    with patch("workers.redis_transport.monotonic", return_value=200):
        channel.check_brpop_deadline()
        channel._brpop_start()
        channel.check_brpop_deadline()
    assert channel._brpop_deadline == 206
    channel.client.connection.disconnect.assert_not_called()


def test_delivered_response_clears_deadline_and_next_command_rearms(channel):
    channel._brpop_start()
    channel.client.parse_response.return_value = (b"runtime_probe", '{"body": "probe"}')
    channel.connection._deliver = Mock()
    assert channel._brpop_read() is True
    channel.connection._deliver.assert_called_once_with({"body": "probe"}, "runtime_probe")
    assert channel._brpop_deadline is None and channel._in_poll is None
    with patch("workers.redis_transport.monotonic", return_value=200):
        channel._brpop_start()
    assert channel._brpop_deadline == 206


def test_send_failure_does_not_leave_old_deadline(channel):
    channel._brpop_deadline = 100
    channel.client.connection.send_command.side_effect = ConnectionError("write failed")
    with pytest.raises(ConnectionError):
        channel._brpop_start()
    assert channel._brpop_deadline is None


@pytest.mark.parametrize("asynchronous", [False, True])
def test_deadline_propagates_through_both_native_poll_paths(channel, asynchronous):
    channel._in_poll = channel.client.connection
    channel._brpop_deadline = 0
    channel.qos.can_consume = Mock(return_value=True)
    cycle = channel.connection.cycle
    assert type(cycle) is MultiChannelPoller
    with pytest.raises(channel.connection.connection_errors, match="BRPOP response deadline exceeded"):
        if asynchronous:
            cycle.on_poll_start()
        else:
            cycle.get(Mock(), timeout=0)


def test_backpressure_does_not_disconnect_busy_worker(channel):
    channel._in_poll = channel.client.connection
    channel._brpop_deadline = 0
    channel.qos.can_consume = Mock(return_value=False)
    channel.connection.cycle.on_poll_start()
    channel.client.connection.disconnect.assert_not_called()
    channel.qos.can_consume.return_value = True
    with pytest.raises(ConnectionError):
        channel.connection.cycle.on_poll_start()


def test_real_hub_tick_propagates_deadline_and_resets_registration(channel):
    channel._in_poll = channel.client.connection
    channel._brpop_deadline = 0
    hub = Hub()
    transport = channel.connection
    channel.client.connection._sock = None
    channel.client.connection.disconnect.side_effect = lambda: channel._on_connection_disconnect(channel._in_poll)
    transport.cycle._fd_to_chan[-1] = (channel, "BRPOP")
    try:
        transport.register_with_event_loop(channel.connection, hub)
        hub.propagate_errors = transport.connection_errors
        with pytest.raises(ConnectionError, match="BRPOP response deadline exceeded"):
            next(hub.create_loop())
        hub.reset()
        hub.timer.clear()
        assert not hub.on_tick and not hub.readers and not hub.writers
        transport.register_with_event_loop(channel.connection, hub)
        assert len(hub.on_tick) == 1
    finally:
        hub.close()


@pytest.mark.parametrize("scheme", ["redis", "rediss"])
def test_transport_is_app_local_and_keeps_native_ssl_and_backend(scheme):
    settings = CelerySettings(
        _env_file=None, REDIS_PASSWORD="test-only", CELERY_APP_BROKER=f"{scheme}://127.0.0.1:6379/5"
    )
    app = create_celery_app(settings, 30, task_packages=())
    untouched = Celery("unrelated", broker="redis://127.0.0.1:6379/5")
    try:
        with patch("redis.Redis.ping", return_value=True), app.connection_for_read() as connection:
            channel = connection.channel()
            assert type(connection.transport) is Transport
            assert type(channel) is Channel
            connection_class = channel.client.connection_pool.connection_class
            assert issubclass(
                connection_class, channel.connection_class_ssl if scheme == "rediss" else channel.connection_class
            )
            if scheme == "rediss":
                assert connection.ssl == {"ssl_cert_reqs": CERT_REQUIRED}
        with untouched.connection_for_read() as connection:
            assert type(connection.transport) is kombu_redis.Transport
        assert type(app.backend).__module__ == "celery.backends.redis"
    finally:
        app.close()
        untouched.close()


def test_replacing_native_cycle_closes_unused_poller():
    app = create_celery_app(CelerySettings(_env_file=None, REDIS_PASSWORD="test-only"), 30, task_packages=())
    try:
        with patch("kombu.transport.redis.MultiChannelPoller") as native, app.connection_for_read() as connection:
            assert type(connection.transport.cycle) is MultiChannelPoller
            native.return_value.poller.close.assert_called_once_with()
    finally:
        app.close()


def test_reconnect_observer_receives_brpop_deadline_and_read_errors_scoped_by_prefix(channel):
    from workers.redis_transport import register_reconnect_observer

    class Observer:
        def __init__(self):
            self.count = 0

        def note_reconnect_error(self):
            self.count += 1

    matching = Observer()
    other = Observer()
    channel.global_keyprefix = "diag:rh:"
    channel.client._prefix_args.side_effect = lambda args: args
    register_reconnect_observer("diag:rh:", matching)
    register_reconnect_observer("other:", other)

    with patch("workers.redis_transport.monotonic", return_value=100):
        channel._brpop_start(timeout=1)
    with patch("workers.redis_transport.monotonic", return_value=106):
        with pytest.raises(ConnectionError, match="BRPOP response deadline exceeded"):
            channel.check_brpop_deadline()
    assert matching.count == 1
    assert other.count == 0

    channel._brpop_start(timeout=1)
    channel.client.parse_response.side_effect = [TimeoutError("read timed out")]
    with pytest.raises(TimeoutError):
        channel._brpop_read()
    assert matching.count == 2
    assert other.count == 0
