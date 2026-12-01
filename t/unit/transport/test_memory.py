from __future__ import annotations

import socket
from collections import deque

import pytest

from kombu import Connection, Consumer, Exchange, Producer, Queue


class test_MemoryTransport:

    def setup_method(self):
        self.c = Connection(transport='memory')
        self.e = Exchange('test_transport_memory')
        self.q = Queue('test_transport_memory',
                       exchange=self.e,
                       routing_key='test_transport_memory')
        self.q2 = Queue('test_transport_memory2',
                        exchange=self.e,
                        routing_key='test_transport_memory2')
        self.fanout = Exchange('test_transport_memory_fanout', type='fanout')
        self.q3 = Queue('test_transport_memory_fanout1',
                        exchange=self.fanout)
        self.q4 = Queue('test_transport_memory_fanout2',
                        exchange=self.fanout)

    def test_driver_version(self):
        assert self.c.transport.driver_version()

    def test_produce_consume_noack(self):
        channel = self.c.channel()
        producer = Producer(channel, self.e)
        consumer = Consumer(channel, self.q, no_ack=True)

        for i in range(10):
            producer.publish({'foo': i}, routing_key='test_transport_memory')

        _received = []

        def callback(message_data, message):
            _received.append(message)

        consumer.register_callback(callback)
        consumer.consume()

        while 1:
            if len(_received) == 10:
                break
            self.c.drain_events()

        assert len(_received) == 10

    def test_produce_consume_fanout(self):
        producer = self.c.Producer()
        consumer = self.c.Consumer([self.q3, self.q4])

        producer.publish(
            {'hello': 'world'},
            declare=consumer.queues,
            exchange=self.fanout,
        )

        assert self.q3(self.c).get().payload == {'hello': 'world'}
        assert self.q4(self.c).get().payload == {'hello': 'world'}
        assert self.q3(self.c).get() is None
        assert self.q4(self.c).get() is None

    def test_produce_consume(self):
        channel = self.c.channel()
        producer = Producer(channel, self.e)
        consumer1 = Consumer(channel, self.q)
        consumer2 = Consumer(channel, self.q2)
        self.q2(channel).declare()

        for i in range(10):
            producer.publish({'foo': i}, routing_key='test_transport_memory')
        for i in range(10):
            producer.publish({'foo': i}, routing_key='test_transport_memory2')

        _received1 = []
        _received2 = []

        def callback1(message_data, message):
            _received1.append(message)
            message.ack()

        def callback2(message_data, message):
            _received2.append(message)
            message.ack()

        consumer1.register_callback(callback1)
        consumer2.register_callback(callback2)

        consumer1.consume()
        consumer2.consume()

        while 1:
            if len(_received1) + len(_received2) == 20:
                break
            self.c.drain_events()

        assert len(_received1) + len(_received2) == 20

        # compression
        producer.publish({'compressed': True},
                         routing_key='test_transport_memory',
                         compression='zlib')
        m = self.q(channel).get()
        assert m.payload == {'compressed': True}

        # queue.delete
        for i in range(10):
            producer.publish({'foo': i}, routing_key='test_transport_memory')
        assert self.q(channel).get()
        self.q(channel).delete()
        self.q(channel).declare()
        assert self.q(channel).get() is None

        # queue.purge
        for i in range(10):
            producer.publish({'foo': i}, routing_key='test_transport_memory2')
        assert self.q2(channel).get()
        self.q2(channel).purge()
        assert self.q2(channel).get() is None

    def test_purge_holds_queue_mutex(self):
        channel = self.c.channel()
        queue = channel._queue_for(self.q.name)

        class GuardedDeque(deque):
            def clear(self):
                acquired = queue.mutex.acquire(blocking=False)
                if acquired:
                    queue.mutex.release()
                assert not acquired
                super().clear()

        queue.queue = GuardedDeque(['first', 'second'])
        assert self.q(channel).purge() == 2
        assert queue.empty()

    def test_drain_events(self):
        with pytest.raises(socket.timeout):
            self.c.drain_events(timeout=0.1)

        c1 = self.c.channel()
        c2 = self.c.channel()

        with pytest.raises(socket.timeout):
            self.c.drain_events(timeout=0.1)

        del c1  # so pyflakes doesn't complain.
        del c2

    def test_drain_events_unregistered_queue(self):
        c1 = self.c.channel()
        producer = self.c.Producer()
        consumer = self.c.Consumer([self.q2])

        producer.publish(
            {'hello': 'world'},
            declare=consumer.queues,
            routing_key=self.q2.routing_key,
            exchange=self.q2.exchange,
        )
        message = consumer.queues[0].get()._raw

        class Cycle:

            def get(self, callback, timeout=None):
                return (message, 'foo'), c1

        self.c.transport.cycle = Cycle()
        self.c.drain_events()

    def test_queue_for(self):
        chan = self.c.channel()
        chan.queues.clear()

        x = chan._queue_for('foo')
        assert x
        assert chan._queue_for('foo') is x

    # see the issue
    # https://github.com/celery/kombu/issues/1050
    def test_producer_on_return(self):
        def on_return(_exception, _exchange, _routing_key, _message):
            pass
        channel = self.c.channel()
        producer = Producer(channel, on_return=on_return)
        consumer = self.c.Consumer([self.q3])

        producer.publish(
            {'hello': 'on return'},
            declare=consumer.queues,
            exchange=self.fanout,
        )

        assert self.q3(self.c).get().payload == {'hello': 'on return'}
        assert self.q3(self.c).get() is None


class test_MemoryExchangeTopology:
    """Exchange-to-exchange bindings on the local (memory) transport."""

    def setup_method(self):
        self.c = Connection(transport='memory')
        self.channel = self.c.channel()
        self.channel.state.clear()
        self.channel.queues.clear()

    def teardown_method(self):
        self.channel.state.clear()
        self.channel.queues.clear()

    def _declare(self, *exchanges):
        bound = [ex(self.channel) for ex in exchanges]
        for ex in bound:
            ex.declare()
        return bound

    def test_message_follows_exchange_chain(self):
        # Business organizes subscriptions by exchange, and merges several
        # subscription entry points into the actual consuming queue.
        topics, orders, audit = self._declare(
            Exchange('chain_topics', 'topic'),
            Exchange('chain_orders', 'topic'),
            Exchange('chain_audit', 'topic'),
        )
        queue = Queue('chain_consumer', exchange=audit,
                      routing_key='orders.#')
        queue(self.channel).declare()

        orders.bind_to(topics, routing_key='orders.*')
        audit.bind_to(orders, routing_key='orders.paid')

        Producer(self.channel, topics).publish(
            {'n': 1}, routing_key='orders.paid')

        message = queue(self.channel).get()
        assert message is not None
        assert message.payload == {'n': 1}
        assert queue(self.channel).get() is None

    def test_merging_paths_delivers_once(self):
        root, left, right, sink = self._declare(
            Exchange('merge_root', 'fanout'),
            Exchange('merge_left', 'fanout'),
            Exchange('merge_right', 'fanout'),
            Exchange('merge_sink', 'fanout'),
        )
        queue = Queue('merge_consumer', exchange=sink)
        queue(self.channel).declare()

        left.bind_to(root)
        right.bind_to(root)
        sink.bind_to(left)
        sink.bind_to(right)

        Producer(self.channel, root).publish({'n': 1})
        assert queue(self.channel).get().payload == {'n': 1}
        assert queue(self.channel).get() is None

    def test_cycle_delivers_once(self):
        a, b, c = self._declare(
            Exchange('cycle_top_a', 'fanout'),
            Exchange('cycle_top_b', 'fanout'),
            Exchange('cycle_top_c', 'fanout'),
        )
        queue = Queue('cycle_top_consumer', exchange=a)
        queue(self.channel).declare()

        b.bind_to(a)
        c.bind_to(b)
        a.bind_to(c)

        Producer(self.channel, b).publish({'n': 1})
        assert queue(self.channel).get().payload == {'n': 1}
        assert queue(self.channel).get() is None

    def test_unbind_stops_routing_and_is_visible(self):
        source, dest = self._declare(
            Exchange('unbind_source', 'direct'),
            Exchange('unbind_dest', 'direct'),
        )
        queue = Queue('unbind_queue', exchange=dest, routing_key='rk')
        queue(self.channel).declare()
        dest.bind_to(source, routing_key='rk')

        manager = self.c.get_manager()
        try:
            assert (('unbind_dest', 'unbind_source', 'rk') in
                    self.channel.list_exchange_bindings())
            assert any(b['destination'] == 'unbind_dest' and
                       b['source'] == 'unbind_source'
                       for b in manager.get_bindings())

            dest.unbind_from(source, routing_key='rk')
            assert (('unbind_dest', 'unbind_source', 'rk') not in
                    self.channel.list_exchange_bindings())
            assert not any(b['destination'] == 'unbind_dest' and
                           b['source'] == 'unbind_source'
                           for b in manager.get_bindings())
        finally:
            manager.close()

        Producer(self.channel, source).publish({'n': 1}, routing_key='rk')
        assert queue(self.channel).get() is None

    def test_exchange_delete_removes_topology(self):
        source, dest = self._declare(
            Exchange('delete_source', 'fanout'),
            Exchange('delete_dest', 'fanout'),
        )
        queue = Queue('delete_queue', exchange=dest)
        queue(self.channel).declare()
        dest.bind_to(source)

        dest.delete()
        assert not list(self.channel.list_exchange_bindings())
        assert 'delete_dest' not in self.channel.state.exchanges

        Producer(self.channel, source).publish({'n': 1})
        assert queue(self.channel).get() is None

    def test_queue_bindings_still_work_alongside(self):
        direct = Exchange('still_direct', 'direct')(self.channel)
        direct.declare()
        queue = Queue('still_queue', exchange=direct, routing_key='rk')
        queue(self.channel).declare()

        Producer(self.channel, direct).publish({'n': 1}, routing_key='rk')
        assert queue(self.channel).get().payload == {'n': 1}
        assert queue(self.channel).get() is None
