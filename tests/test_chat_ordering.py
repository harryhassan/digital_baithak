"""Tests for ordered, duplicate-free per-sender chat delivery."""

from src.chat.holdback_queue import SenderFIFOQueue
from src.chat.chat_manager import ChatManager
from src.membership.peer_table import PeerTable
from src.protocol.constants import MsgType
from src.protocol.packet import Packet


class FakeReliableSocket:
    def __init__(self, sender_id: str = "LOCAL001", acknowledged: bool = True) -> None:
        self.sender_id = sender_id
        self.acknowledged = acknowledged
        self.handlers = {}
        self.sent: list[tuple[Packet, tuple[str, int]]] = []

    def register_handler(self, msg_type, handler) -> None:
        self.handlers[msg_type] = handler

    def send_reliable(self, packet: Packet, address: tuple[str, int]) -> int:
        self.sent.append((packet, address))
        return len(self.sent)

    def wait_for_ack(self, _seq_num: int, timeout=None) -> bool:
        return self.acknowledged


def _peer_table() -> PeerTable:
    table = PeerTable()
    table.upsert_peer("LOCAL001", "127.0.0.1", 9000)
    table.upsert_peer("PEER0001", "127.0.0.1", 9001)
    table.upsert_peer("PEER0002", "127.0.0.1", 9002)
    return table


def test_out_of_order_messages_are_delivered_in_sender_order() -> None:
    queue = SenderFIFOQueue()
    delivered: list[dict[str, int]] = []

    for sequence in (1, 4, 2, 3):
        delivered.extend(queue.add_message("peer-a", sequence, {"seq": sequence}))

    assert delivered == [{"seq": 1}, {"seq": 2}, {"seq": 3}, {"seq": 4}]
    assert [message["seq"] for message in delivered] == [1, 2, 3, 4]
    assert queue.next_expected_seq["peer-a"] == 5
    assert queue.holdback_buffer["peer-a"] == {}


def test_new_member_accepts_current_sender_sequence_without_missing_old_history() -> None:
    queue = SenderFIFOQueue()

    assert queue.add_message("peer-a", 24, {"seq": 24}) == [{"seq": 24}]
    assert queue.add_message("peer-a", 25, {"seq": 25}) == [{"seq": 25}]
    assert queue.next_expected_seq["peer-a"] == 26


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
        "peer-b": [2],
    }
    assert len(delivered_by_sender["peer-a"]) == len(set(delivered_by_sender["peer-a"]))
    assert len(delivered_by_sender["peer-b"]) == len(set(delivered_by_sender["peer-b"]))


def test_group_chat_broadcasts_to_all_active_remote_peers() -> None:
    socket = FakeReliableSocket()
    manager = ChatManager(socket, _peer_table())

    assert manager.send_message("hello everyone") == 1
    assert [address for _, address in socket.sent] == [
        ("127.0.0.1", 9001),
        ("127.0.0.1", 9002),
    ]
    assert all(packet.msg_type == MsgType.CHAT_MSG for packet, _ in socket.sent)
    assert all(packet.json_payload()["message"] == "hello everyone" for packet, _ in socket.sent)


def test_group_chat_reports_delivery_acknowledgments() -> None:
    socket = FakeReliableSocket(acknowledged=True)
    manager = ChatManager(socket, _peer_table())

    report = manager.send_message_with_delivery("seen by peers")

    assert report.chat_seq == 1
    assert report.sent_peer_ids == ("PEER0001", "PEER0002")
    assert report.failed_peer_ids == ()
    assert len(socket.sent) == 2


def test_group_chat_reports_peers_that_do_not_acknowledge() -> None:
    socket = FakeReliableSocket(acknowledged=False)
    manager = ChatManager(socket, _peer_table())

    report = manager.send_message_with_delivery("delivery uncertain")

    assert report.sent_peer_ids == ()
    assert report.failed_peer_ids == ("PEER0001", "PEER0002")


def test_private_message_is_sent_only_to_target_and_delivered_only_to_target() -> None:
    socket = FakeReliableSocket()
    callbacks: list[dict] = []
    manager = ChatManager(socket, _peer_table(), callbacks.append)

    manager.send_private_message("PEER0001", "secret")
    assert len(socket.sent) == 1
    packet, address = socket.sent[0]
    assert address == ("127.0.0.1", 9001)
    assert packet.msg_type == MsgType.PRIVATE_MSG
    assert packet.json_payload() == {"to_peer_id": "PEER0001", "text": "secret"}

    unrelated = Packet.from_json(
        MsgType.PRIVATE_MSG,
        7,
        "PEER0002",
        {"to_peer_id": "OTHER001", "text": "not for local peer"},
    )
    manager._handle_private_packet(unrelated, ("127.0.0.1", 9002))
    assert callbacks == []

    addressed = Packet.from_json(
        MsgType.PRIVATE_MSG,
        8,
        "PEER0001",
        {"to_peer_id": "LOCAL001", "text": "secret reply"},
    )
    manager._handle_private_packet(addressed, ("127.0.0.1", 9001))
    assert callbacks == [
        {
            "sender_id": "PEER0001",
            "to_peer_id": "LOCAL001",
            "text": "secret reply",
            "private": True,
        }
    ]


def test_reset_sender_allows_rejoining_peer_messages_immediately() -> None:
    queue = SenderFIFOQueue()

    assert queue.add_message("peer-a", 1, {"seq": 1}) == [{"seq": 1}]
    assert queue.add_message("peer-a", 2, {"seq": 2}) == [{"seq": 2}]
    queue.reset_sender("peer-a")

    assert queue.add_message("peer-a", 5, {"seq": 5}) == [{"seq": 5}]
    assert queue.next_expected_seq["peer-a"] == 6
    assert queue.holdback_buffer["peer-a"] == {}
