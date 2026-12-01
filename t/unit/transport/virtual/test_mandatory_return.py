"""Tests for mandatory message returns on virtual transports.

Virtual transports route synchronously, so an unroutable message
published with ``mandatory=True`` is handed back through the same
``channel.events['basic_return']`` convention used by the real AMQP
transport and by :class:`kombu.Producer`'s ``on_return`` callback:

    (exception, exchange, routing_key, message)

The returned message keeps its content and routing identity, and the
return itself must never be treated as a delivery/consumption.
"""

from __future__ import annotations

import warnings

import pytest
from amqp.exceptions import RecoverableConnectionError

from kombu import Connection, Exchange, Producer, Queue
from kombu.exceptions import ChannelError
from kombu.transport import memory, virtual
from kombu.utils.uuid import uuid

UNROUTABLE_KEY = 'mandatory-return-unroutable'


class test_MemoryMandatoryReturn:
    """End-to-end behaviour through the in-memory virtual transport."""

    def setup_method(self):
        self.connection = Connection(transport='memory')
        self.channel = self.connection.channel()
        self.exchange = Exchange('test_mandatory_return_ex', type='direct')
        self.routing_key = 'test_mandatory_return_rk'
        self.bound_queue = Queue(
            'test_mandatory_return_q',
            exchange=self.exchange,
            routing_key=self.routing_key,
        )
        self.bound_queue(self.channel).declare()

    def _producer(self, returned=None, **kwargs):
        if returned is None:
            returned = []

        def on_return(exception, exchange, routing_key, message):
            returned.append((exception, exchange, routing_key, message))

        producer = Producer(self.channel, on_return=on_return, **kwargs)
        return producer, returned

    def test_unroutable_mandatory_message_is_returned_with_identity(self):
        producer, returned = self._producer()

        producer.publish(
            {'hello': 'mandatory'},
            exchange=self.exchange,
            routing_key=UNROUTABLE_KEY,
            mandatory=True,
            headers={'x-custom': 'header-value'},
            correlation_id='correlation-1',
        )

        assert len(returned) == 1
        exception, exchange, routing_key, message = returned[0]

        # AMQP-compatible error descriptor (313 NO_ROUTE).
        assert isinstance(exception, ChannelError)
        assert exception.reply_code == 313
        assert exception.reply_text == 'NO_ROUTE'
        assert exception.method_name == 'Basic.return'

        # Routing identity is preserved exactly as published.
        assert exchange == self.exchange.name
        assert routing_key == UNROUTABLE_KEY
        assert message.delivery_info['exchange'] == self.exchange.name
        assert message.delivery_info['routing_key'] == UNROUTABLE_KEY

        # Message content, headers and properties are preserved.
        assert message.payload == {'hello': 'mandatory'}
        assert message.headers['x-custom'] == 'header-value'
        assert message.properties['correlation_id'] == 'correlation-1'
        assert message.content_type == 'application/json'

    def test_returned_message_body_preserves_serialized_content(self):
        producer, returned = self._producer()

        producer.publish(
            {'answer': 42}, exchange=self.exchange,
            routing_key=UNROUTABLE_KEY, mandatory=True,
        )

        message = returned[0][3]
        assert message.body == b'{"answer": 42}'
        assert message.payload == {'answer': 42}

    def test_routable_mandatory_message_is_not_returned(self):
        producer, returned = self._producer()

        producer.publish(
            {'ok': True},
            exchange=self.exchange,
            routing_key=self.routing_key,
            mandatory=True,
        )

        assert returned == []
        received = self.bound_queue(self.channel).get(no_ack=True)
        assert received.payload == {'ok': True}
        assert self.bound_queue(self.channel).get(no_ack=True) is None

    def test_non_mandatory_unroutable_message_keeps_legacy_handling(self):
        producer, returned = self._producer()

        producer.publish(
            {'dropped': True}, exchange=self.exchange,
            routing_key=UNROUTABLE_KEY,
        )

        # Default publishing never emits a basic_return.
        assert returned == []

    def test_return_is_not_a_delivery_or_consumption(self):
        producer, returned = self._producer()

        producer.publish(
            {'returned': True}, exchange=self.exchange,
            routing_key=UNROUTABLE_KEY, mandatory=True,
        )

        assert len(returned) == 1
        # The return path must not create QoS/delivery state ...
        assert self.channel._qos is None
        # ... and must not land in any queue that has a binding.
        assert self.bound_queue(self.channel).get(no_ack=True) is None

        # The caller owns the returned message and can republish it.
        message = returned[0][3]
        producer.publish(
            message.payload, exchange=self.exchange,
            routing_key=self.routing_key, mandatory=True,
        )
        received = self.bound_queue(self.channel).get(no_ack=True)
        assert received.payload == {'returned': True}

    def test_return_callback_registered_directly_on_channel(self):
        calls = []
        self.channel.events['basic_return'].add(
            lambda exception, exchange, routing_key, message:
                calls.append((exception, exchange, routing_key, message))
        )

        message = self.channel.prepare_message(
            '{"direct": "events"}',
            content_type='application/json',
            content_encoding='utf-8',
        )
        self.channel.basic_publish(
            message, self.exchange.name, UNROUTABLE_KEY, mandatory=True,
        )

        assert len(calls) == 1
        _, exchange, routing_key, returned_message = calls[0]
        assert exchange == self.exchange.name
        assert routing_key == UNROUTABLE_KEY
        assert returned_message.payload == {'direct': 'events'}

    def test_mandatory_without_handler_raises_amqp_error(self):
        producer = Producer(self.channel)

        with pytest.raises(ChannelError) as exc_info:
            producer.publish(
                {'x': 1}, exchange=self.exchange,
                routing_key=UNROUTABLE_KEY, mandatory=True,
            )
        assert exc_info.value.reply_code == 313

    def test_connection_bound_producer_registers_return_on_default_channel(self):
        returned = []
        producer = Producer(self.connection, on_return=lambda *a: returned.append(a))

        # The exchange is declared on a separate channel but the memory
        # broker state (bindings) is shared across channels/connections.
        producer.publish(
            {'via': 'connection'}, exchange=self.exchange,
            routing_key=UNROUTABLE_KEY, mandatory=True,
            declare=[self.exchange],
        )

        assert len(returned) == 1
        assert returned[0][2] == UNROUTABLE_KEY
        assert returned[0][3].payload == {'via': 'connection'}

    def test_fanout_routed_message_is_not_returned(self):
        fanout = Exchange('test_mandatory_return_fanout', type='fanout')
        fanout_queue = Queue('test_mandatory_return_fanout_q', exchange=fanout)
        fanout_queue(self.channel).declare()

        producer, returned = self._producer()
        producer.publish(
            {'fanout': True}, exchange=fanout, mandatory=True,
        )

        assert returned == []
        received = fanout_queue(self.channel).get(no_ack=True)
        assert received.payload == {'fanout': True}

    def test_default_exchange_mandatory_missing_queue_is_returned(self):
        # The historical #1050 repro: the memory transport lazily
        # auto-creates the destination queue in ``_put``, which used to
        # make a mandatory publish look routed.  With the return feature
        # the missing destination queue is reported instead.
        missing_key = f'test_mandatory_anon_missing_{uuid()}'
        producer, returned = self._producer()

        producer.publish(
            {'anon': True}, routing_key=missing_key, mandatory=True,
        )

        assert len(returned) == 1
        exception, exchange, routing_key, message = returned[0]
        assert isinstance(exception, ChannelError)
        assert exchange == ''
        assert routing_key == missing_key
        assert message.delivery_info['exchange'] == ''
        assert message.delivery_info['routing_key'] == missing_key
        assert message.payload == {'anon': True}
        # The absent queue must not have been auto-created and the
        # message must not have been enqueued/consumed.
        assert missing_key not in memory.Channel.queues

    def test_default_exchange_mandatory_existing_queue_is_routed(self):
        existing_key = f'test_mandatory_anon_existing_{uuid()}'
        self.channel.queue_declare(existing_key)
        producer, returned = self._producer()

        producer.publish(
            {'anon': 'ok'}, routing_key=existing_key, mandatory=True,
        )

        assert returned == []
        message = self.channel.basic_get(existing_key)
        assert message is not None
        assert message.payload == {'anon': 'ok'}

    def test_default_exchange_non_mandatory_still_auto_creates_queue(self):
        auto_key = f'test_mandatory_anon_auto_{uuid()}'
        producer, returned = self._producer()

        producer.publish({'anon': 'auto'}, routing_key=auto_key)

        assert returned == []
        # Legacy behaviour: ``_put`` lazily creates the queue.
        assert auto_key in memory.Channel.queues
        message = self.channel.basic_get(auto_key)
        assert message is not None
        assert message.payload == {'anon': 'auto'}


class test_MandatoryReturnDeadletterCoexistence:
    """The return decision is based on bindings, not the DLQ fallback."""

    def test_mandatory_return_fires_and_deadletter_still_receives(self):
        connection = Connection(
            transport='memory',
            transport_options={'deadletter_queue': 'test_mandatory_dlq'},
        )
        channel = connection.channel()
        try:
            exchange = Exchange('test_mandatory_dl_ex', type='direct')
            exchange(channel).declare()
            deadletter = Queue('test_mandatory_dlq')(channel)

            returned = []
            producer = Producer(channel, on_return=lambda *a: returned.append(a))

            with warnings.catch_warnings():
                warnings.simplefilter('ignore')
                producer.publish(
                    {'dl': 1}, exchange=exchange,
                    routing_key='no-such-binding', mandatory=True,
                )

            # Mandatory return is still raised for a genuinely unroutable
            # message even though the dead-letter queue is configured.
            assert len(returned) == 1
            assert returned[0][1] == exchange.name
            assert returned[0][2] == 'no-such-binding'
            assert returned[0][3].payload == {'dl': 1}

            # The existing dead-letter handling is untouched: the message
            # is still buffered in the configured dead-letter queue.
            dead = deadletter.get(no_ack=True)
            assert dead is not None
            assert dead.payload == {'dl': 1}

            # Ordinary publishes keep using the dead-letter path and do
            # not trigger a return.
            with warnings.catch_warnings():
                warnings.simplefilter('ignore')
                producer.publish(
                    {'dl': 2}, exchange=exchange,
                    routing_key='no-such-binding',
                )
            assert len(returned) == 1
            dead = deadletter.get(no_ack=True)
            assert dead.payload == {'dl': 2}
        finally:
            channel.close()
            connection.close()


class test_MandatoryReturnRetry:
    """Routing result stays attributable to one publish across retries."""

    def test_return_dispatched_once_after_transient_reconnect(self):
        state = {'failures': 1, 'returns': []}

        class ReconnectingChannel(memory.Channel):
            queues = {}

            def basic_publish(self, message, **kwargs):
                if state['failures']:
                    state['failures'] -= 1
                    raise RecoverableConnectionError('simulated disconnect')
                return super().basic_publish(message, **kwargs)

        class ReconnectingTransport(memory.Transport):
            Channel = ReconnectingChannel
            global_state = virtual.BrokerState()

        connection = Connection(transport=ReconnectingTransport)
        returned = []
        producer = Producer(
            connection, on_return=lambda *a: returned.append(a),
        )
        exchange = Exchange('test_mandatory_retry_ex', type='direct')

        producer.publish(
            {'retry': 1}, exchange=exchange,
            routing_key='retry-unroutable', mandatory=True,
            retry=True, retry_policy={'max_retries': 3},
            declare=[exchange],
        )

        # The first attempt failed before routing; the retried attempt
        # reaches the virtual router and returns exactly once.
        assert state['failures'] == 0
        assert len(returned) == 1
        exception, ex_name, routing_key, message = returned[0]
        assert isinstance(exception, ChannelError)
        assert ex_name == exchange.name
        assert routing_key == 'retry-unroutable'
        assert message.payload == {'retry': 1}

        # The producer's callback is registered on the revived channel.
        assert producer.channel.events['basic_return']
        connection.close()


class test_VirtualChannelReturnPrimitives:
    """Unit-level checks for the base virtual channel machinery."""

    def setup_method(self):
        self.connection = Connection(
            transport='kombu.transport.virtual:Transport',
        )
        self.channel = self.connection.channel()

    def teardown_method(self):
        self.channel.close()

    def test_events_are_per_channel(self):
        other = self.connection.channel()
        try:
            assert isinstance(self.channel.events, dict)
            assert self.channel.events is not other.events
            self.channel.events['basic_return'].add(object())
            assert not other.events['basic_return']
        finally:
            other.close()

    def test_basic_return_invokes_handlers_with_amqp_error(self):
        calls = []
        self.channel.events['basic_return'].add(
            lambda *args: calls.append(args),
        )
        message = self.channel.prepare_message(
            '{"primitive": true}',
            content_type='application/json',
            content_encoding='utf-8',
        )
        # basic_publish augments the message (body encoding, delivery tag
        # and routing identity) before routing and returning it.
        self.channel._inplace_augment_message(message, 'ex', 'rk')

        exc = self.channel._basic_return(message, 'ex', 'rk')

        assert len(calls) == 1
        callback_exc, exchange, routing_key, returned = calls[0]
        assert callback_exc is exc
        assert isinstance(exc, ChannelError)
        assert exchange == 'ex'
        assert routing_key == 'rk'
        assert returned.payload == {'primitive': True}

    def test_basic_return_without_handlers_raises(self):
        message = self.channel.prepare_message('{}')
        with pytest.raises(ChannelError) as exc_info:
            self.channel._basic_return(message, 'ex', 'rk')
        assert exc_info.value.reply_code == 313

    def test_has_route_uses_bindings_not_deadletter_default(self):
        self.channel.deadletter_queue = 'some-dead-letter'
        self.channel.exchange_declare('route-ex', 'direct')
        # No bindings at all: the dead-letter fallback must not count as
        # a route for the mandatory decision.
        assert self.channel._has_route('route-ex', 'whatever') is False

        self.channel.queue_declare('route-q')
        self.channel.queue_bind('route-q', 'route-ex', 'match')
        assert self.channel._has_route('route-ex', 'match') is True
        assert self.channel._has_route('route-ex', 'other') is False

    def test_basic_publish_mandatory_unroutable_calls_return(self):
        calls = []
        self.channel.events['basic_return'].add(lambda *a: calls.append(a))
        self.channel.exchange_declare('pub-ex', 'direct')
        message = self.channel.prepare_message(
            '{"a": "b"}',
            content_type='application/json',
            content_encoding='utf-8',
        )

        self.channel.basic_publish(
            message, 'pub-ex', 'missing', mandatory=True,
        )

        assert len(calls) == 1
        assert calls[0][1:3] == ('pub-ex', 'missing')
        assert calls[0][3].payload == {'a': 'b'}
