"""Tests for ordered, duplicate-free per-sender chat delivery."""

from src.chat.holdback_queue import SenderFIFOQueue


def test_out_of_order_messages_are_delivered_in_sender_order() -> None:
    queue = SenderFIFOQueue()
    delivered: list[dict[str, int]] = []

    for sequence in (4, 2, 1, 3):
        delivered.extend(queue.add_message("peer-a", sequence, {"seq": sequence}))

    assert delivered == [{"seq": 1}, {"seq": 2}, {"seq": 3}, {"seq": 4}]
    assert [message["seq"] for message in delivered] == [1, 2, 3, 4]
    assert queue.next_expected_seq["peer-a"] == 5
    assert queue.holdback_buffer["peer-a"] == {}


def test_duplicate_injection_is_dropped_without_duplicate_delivery() -> None:
    queue = SenderFIFOQueue()

    assert queue.add_message("peer-a", 1, {"seq": 1}) == [{"seq": 1}]
    assert queue.add_message("peer-a", 2, {"seq": 2}) == [{"seq": 2}]
    assert queue.add_message("peer-a", 2, {"seq": 2}) == []
    assert queue.add_message("peer-a", 1, {"seq": 1}) == []
    assert queue.next_expected_seq["peer-a"] == 3


def test_interleaved_senders_keep_independent_fifo_streams() -> None:
    queue = SenderFIFOQueue()
    delivered_by_sender: dict[str, list[int]] = {"peer-a": [], "peer-b": []}

    arrivals = (
        ("peer-a", 1),
        ("peer-b", 2),
        ("peer-a", 3),
        ("peer-b", 1),
        ("peer-a", 2),
    )
    for sender_id, sequence in arrivals:
        delivered = queue.add_message(sender_id, sequence, {"seq": sequence})
        delivered_by_sender[sender_id].extend(message["seq"] for message in delivered)

    assert delivered_by_sender == {
        "peer-a": [1, 2, 3],
        "peer-b": [1, 2],
    }
    assert len(delivered_by_sender["peer-a"]) == len(set(delivered_by_sender["peer-a"]))
    assert len(delivered_by_sender["peer-b"]) == len(set(delivered_by_sender["peer-b"]))
