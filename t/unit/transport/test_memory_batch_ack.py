"""Tests for AMQP-compatible batch acknowledgement in the local transport.

Covers the fix for ``basic_ack(..., multiple=True)`` on the virtual
(``memory://``) transport:

* acknowledging a delivery with ``multiple=True`` acknowledges every
  outstanding delivery up to and including it (in delivery order);
* the prefetch/consumption quota is released for all of them;
* recovery (``basic_recover`` / ``restore_unacked`` / shutdown restore)
  only redelivers deliveries that were never acknowledged;
* single acknowledgement and rejection keep working unchanged.
"""

from __future__ import annotations

from kombu import Connection, Consumer, Queue
from kombu.transport import virtual
from kombu.utils.uuid import uuid


class test_QoSBatchAck:
    """Unit tests for :class:`virtual.QoS` multiple acknowledgement."""

    def setup_method(self):
        self.conn = Connection(transport='kombu.transport.virtual:Transport')
        self.channel = self.conn.channel()
        self.qos = virtual.QoS(self.channel, prefetch_count=10)

    def teardown_method(self):
        self.qos._on_collect.cancel()
        self.conn.close()

    def _append(self, n, tags=None):
        messages = []
        for i in range(n):
            tag = tags[i] if tags is not None else i
            message = object()
            self.qos.append(message, tag)
            messages.append(message)
        return messages

    def test_single_ack_marks_only_the_tag(self):
        self._append(3)
        self.qos.ack(1)

        assert self.qos._dirty == {1}
        # Two deliveries remain outstanding (tags 0 and 2).
        assert self.qos.can_consume_max_estimate() == 8

        self.qos._flush()
        assert list(self.qos._delivered) == [0, 2]
        assert self.qos._dirty == set()

    def test_multiple_ack_marks_prefix_with_integer_tags(self):
        self._append(5)

        self.qos.ack(2, multiple=True)

        assert self.qos._dirty == {0, 1, 2}
        # Three slots released out of five outstanding.
        assert self.qos.can_consume()
        assert self.qos.can_consume_max_estimate() == 8

        self.qos._flush()
        assert list(self.qos._delivered) == [3, 4]

    def test_multiple_ack_uses_delivery_order_for_uuid_tags(self):
        tags = [uuid() for _ in range(4)]
        self._append(4, tags=tags)

        # UUID tags are not orderable as values; the OrderedDict insertion
        # order (delivery order) defines the AMQP "up to and including".
        self.qos.ack(tags[2], multiple=True)

        assert self.qos._dirty == set(tags[:3])
        assert tags[3] not in self.qos._dirty
        assert self.qos.can_consume_max_estimate() == 10 - 1

    def test_multiple_ack_at_last_tag_acks_everything(self):
        qos = virtual.QoS(self.channel, prefetch_count=4)
        qos._on_collect.cancel()
        for i in range(4):
            qos.append(object(), i)
        assert not qos.can_consume()
        assert qos.can_consume_max_estimate() == 0

        qos.ack(3, multiple=True)

        assert qos._dirty == {0, 1, 2, 3}
        assert qos.can_consume()
        assert qos.can_consume_max_estimate() == 4
        qos._flush()
        assert not qos._delivered

    def test_multiple_ack_after_some_single_acks(self):
        self._append(4)
        self.qos.ack(1)  # already acked individually, not yet flushed

        self.qos.ack(3, multiple=True)

        assert self.qos._dirty == {0, 1, 2, 3}

    def test_restore_unacked_after_batch_ack_only_restores_unacked(self):
        restored = []
        self.channel._restore = restored.append
        messages = self._append(5)

        self.qos.ack(2, multiple=True)          # deliveries 0, 1, 2 acked
        self.qos.reject(3, requeue=False)         # delivery 3 discarded

        errors = self.qos.restore_unacked()

        assert errors == []
        assert restored == [messages[4]]
        assert not self.qos._delivered

    def test_restore_unacked_after_full_batch_ack_restores_nothing(self):
        restored = []
        self.channel._restore = restored.append
        self._append(5)

        self.qos.ack(4, multiple=True)

        assert self.qos.restore_unacked() == []
        assert restored == []

    def test_unknown_anchor_falls_back_to_single_tag(self):
        self._append(3)
        self.qos._flush()  # nothing dirty; delivered still {0,1,2}

        # Anchor not present: behave like a plain ack of that tag and do
        # not swallow the still-outstanding deliveries.
        self.qos.ack('never-delivered', multiple=True)

        assert self.qos._dirty == {'never-delivered'}
        assert list(self.qos._delivered) == [0, 1, 2]


class test_MemoryTransportBatchAck:
    """End-to-end batch acknowledgement against ``memory://``."""

    def setup_method(self):
        self.conn = Connection(transport='memory')
        self.channel = self.conn.channel()
        self.queue_name = f'batch-ack-{uuid()}'
        self.queue = Queue(self.queue_name, channel=self.channel)
        self.queue.declare()
        self.producer = self.conn.Producer()

    def teardown_method(self):
        self.channel.close()
        self.conn.close()

    def _publish(self, n):
        for i in range(n):
            self.producer.publish(
                {'i': i}, routing_key=self.queue_name, serializer='json',
            )

    def _get_all(self, n, prefetch=10):
        self.channel.basic_qos(prefetch_count=prefetch)
        return [self.channel.basic_get(self.queue_name) for _ in range(n)]

    def _queued_payloads(self, channel=None):
        channel = channel or self.channel
        payloads = []
        while True:
            message = channel.basic_get(self.queue_name)
            if message is None:
                break
            payloads.append(message.payload)
        return payloads

    def test_batch_ack_releases_prefetch_quota(self):
        self._publish(5)
        messages = self._get_all(5, prefetch=5)
        qos = self.channel.qos

        assert len(qos._delivered) == 5
        assert not qos.can_consume()
        assert qos.can_consume_max_estimate() == 0

        # Batch-ack the whole processed set via the last delivery.
        messages[-1].ack(multiple=True)

        assert qos._dirty == {m.delivery_tag for m in messages}
        assert qos.can_consume()
        assert qos.can_consume_max_estimate() == 5

        # The dirty markers are physically removed on the next append/flush.
        qos._flush()
        assert not qos._delivered
        assert not qos._dirty

    def test_batch_ack_prefix_releases_only_prefix_slots(self):
        self._publish(5)
        messages = self._get_all(5, prefetch=10)

        # Ack the first three via the third delivery's tag.
        messages[2].ack(multiple=True)

        qos = self.channel.qos
        assert qos._dirty == {m.delivery_tag for m in messages[:3]}
        assert qos.can_consume_max_estimate() == 10 - (5 - 3)

    def test_recover_after_batch_ack_redelivers_only_unacked(self):
        self._publish(5)
        messages = self._get_all(5)

        messages[2].ack(multiple=True)          # ack 0, 1, 2
        messages[3].reject(requeue=False)       # discard 3
        # message 4 stays unacked

        self.channel.basic_recover(requeue=True)

        assert self._queued_payloads() == [{'i': 4}]

    def test_recover_after_full_batch_ack_redelivers_nothing(self):
        self._publish(5)
        messages = self._get_all(5)

        messages[-1].ack(multiple=True)

        self.channel.basic_recover(requeue=True)

        assert self._queued_payloads() == []

    def test_shutdown_restore_after_batch_ack_only_touches_unacked(self):
        self._publish(5)
        messages = self._get_all(5)

        messages[2].ack(multiple=True)          # ack 0, 1, 2
        messages[3].reject(requeue=False)       # discard 3
        # message 4 is the only genuinely unacked delivery.

        self.channel.do_restore = True
        self.channel.qos.restore_unacked_once()

        # Only the genuinely unacked delivery comes back; reprocess and
        # acknowledge it, as a recovered consumer would.
        redelivered = []
        while True:
            message = self.channel.basic_get(self.queue_name)
            if message is None:
                break
            redelivered.append(message.payload)
            message.ack()
        assert redelivered == [{'i': 4}]
        assert self.channel.qos._delivered.restored

    def test_close_with_restore_redelivers_only_unacked_to_new_channel(self):
        self._publish(4)
        messages = self._get_all(4)

        messages[1].ack(multiple=True)          # ack 0, 1
        messages[2].reject(requeue=False)       # discard 2
        # message 3 remains unacked.

        self.channel.do_restore = True
        self.channel.close()

        # The memory backend state is global; a fresh channel sees the
        # restored queue, mirroring a consumer restart.
        new_connection = Connection(transport='memory')
        try:
            new_channel = new_connection.channel()
            assert self._queued_payloads(new_channel) == [{'i': 3}]
            new_channel.close()
        finally:
            new_connection.close()

    def test_consumer_batch_ack_flow(self):
        self._publish(5)
        self.channel.basic_qos(prefetch_count=5)
        received = []

        with Consumer(
            self.channel, [self.queue],
            callbacks=[lambda body, message: received.append(message)],
        ) as consumer:
            consumer.consume()
            for _ in range(5):
                self.conn.drain_events(timeout=1)

        assert [m.payload for m in received] == [{'i': i} for i in range(5)]

        # The business processed the whole batch; confirm it with one
        # batch acknowledgement.
        received[-1].ack(multiple=True)
        assert self.channel.qos.can_consume_max_estimate() == 5

        # A recovery cycle (e.g. connection loss / restart) must not
        # redeliver the already completed batch.
        self.channel.basic_recover(requeue=True)
        assert self._queued_payloads() == []

    def test_individual_acks_still_work(self):
        self._publish(3)
        messages = self._get_all(3)

        for message in messages:
            message.ack()

        self.channel.qos._flush()
        assert not self.channel.qos._delivered
        self.channel.basic_recover(requeue=True)
        assert self._queued_payloads() == []

    def test_reject_with_requeue_still_works_alongside_batch_ack(self):
        self._publish(4)
        messages = self._get_all(4)

        messages[1].ack(multiple=True)          # ack 0, 1
        messages[2].reject(requeue=True)        # requeue 2
        messages[3].reject(requeue=False)       # discard 3

        self.channel.basic_recover(requeue=True)

        # The batch ack covered 0 and 1; delivery 2 was requeued by the
        # reject and delivery 3 was discarded, so only payload i=2 returns.
        assert self._queued_payloads() == [{'i': 2}]

    def test_batch_ack_result_matches_individual_acks(self):
        """Same business outcome whether the batch is acked singly or bulk."""
        def run(use_multiple):
            conn = Connection(transport='memory')
            channel = conn.channel()
            name = f'ack-style-{uuid()}'
            Queue(name, channel=channel).declare()
            producer = conn.Producer()
            for i in range(4):
                producer.publish({'i': i}, routing_key=name,
                                 serializer='json')
            channel.basic_qos(prefetch_count=10)
            msgs = [channel.basic_get(name) for _ in range(4)]
            if use_multiple:
                msgs[-1].ack(multiple=True)
            else:
                for message in msgs:
                    message.ack()
            channel.basic_recover(requeue=True)
            remaining = []
            while True:
                message = channel.basic_get(name)
                if message is None:
                    break
                remaining.append(message.payload)
            channel.close()
            conn.close()
            return remaining

        assert run(use_multiple=False) == []
        assert run(use_multiple=True) == []
