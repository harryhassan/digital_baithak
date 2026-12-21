"""Thread-safe per-sender FIFO hold-back queue for ordered chat delivery."""

from __future__ import annotations

import threading
from typing import Any


class SenderFIFOQueue:
    """Buffer out-of-order messages and deliver each sender's stream in order.

    Sequence numbers are tracked independently for every ``sender_id``.  A
    message is delivered immediately when it has the next expected sequence;
    any consecutive messages already buffered behind it are delivered in the
    same operation.  Older messages and duplicate buffered messages are
    ignored.
    """

    def __init__(self, start_sequence: int = 1) -> None:
        """Create an empty queue whose first expected sequence is ``start_sequence``."""
        if start_sequence < 0:
            raise ValueError("start_sequence must be non-negative")

        self._start_sequence = start_sequence
        self.next_expected_seq: dict[str, int] = {}
        self.holdback_buffer: dict[str, dict[int, dict[str, Any]]] = {}
        self._lock = threading.Lock()

    def add_message(
        self, sender_id: str, msg_seq: int, message: dict[str, Any]
    ) -> list[dict[str, Any]]:
        """Accept one message and return messages ready for ordered delivery.

        The returned list contains the newly deliverable message followed by
        any consecutive messages drained from the sender's hold-back buffer.
        Returning an empty list means the message was buffered or discarded as
        a duplicate/old message.
        """
        if not sender_id:
            raise ValueError("sender_id must not be empty")
        if msg_seq < 0:
            raise ValueError("msg_seq must be non-negative")

        with self._lock:
            # A peer may join after the sender has already used sequence 1.
            # Start that sender's stream at its first observed message so a
            # newcomer does not hold every later chat message forever waiting
            # for history it could never have received.
            if sender_id not in self.next_expected_seq:
                self.next_expected_seq[sender_id] = msg_seq
            expected = self.next_expected_seq[sender_id]
            sender_buffer = self.holdback_buffer.setdefault(sender_id, {})

            if msg_seq < expected or msg_seq in sender_buffer:
                return []

            if msg_seq > expected:
                sender_buffer[msg_seq] = message
                return []

            delivered = [message]
            expected += 1
            while expected in sender_buffer:
                delivered.append(sender_buffer.pop(expected))
                expected += 1

            self.next_expected_seq[sender_id] = expected
            return delivered

    def push(
        self, sender_id: str, msg_seq: int, message: dict[str, Any]
    ) -> list[dict[str, Any]]:
        """Alias for :meth:`add_message` for queue-style callers."""
        return self.add_message(sender_id, msg_seq, message)

    def receive(
        self, sender_id: str, msg_seq: int, message: dict[str, Any]
    ) -> list[dict[str, Any]]:
        """Alias for :meth:`add_message` for packet-receive callers."""
        return self.add_message(sender_id, msg_seq, message)

    def reset_sender(self, sender_id: str) -> None:
        """Clear sequence tracking for a departed peer so a later rejoin is not blocked."""
        if not sender_id:
            return
        with self._lock:
            self.next_expected_seq.pop(sender_id, None)
            self.holdback_buffer.pop(sender_id, None)
