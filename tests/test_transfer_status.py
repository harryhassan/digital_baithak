"""Validation and fan-out for peer-visible upload activity packets."""

from types import SimpleNamespace

from src.cli.app import PeerCLI
from src.membership.peer_table import PeerInfo
from src.protocol.constants import MsgType
from src.protocol.packet import Packet


def test_transfer_status_notifies_ui_of_valid_remote_upload() -> None:
    received = []
    peer = SimpleNamespace(on_transfer_status=received.append)
    packet = Packet.from_json(
        MsgType.TRANSFER_STATUS,
        1,
        "UPLOADER",
        {
            "transfer_id": "upload-1",
            "filename": "lecture.zip",
            "direction": "upload",
            "state": "uploading",
            "completed_bytes": 50,
            "total_bytes": 100,
        },
    )

    PeerCLI._handle_transfer_status(peer, packet, ("192.0.2.1", 9001))

    assert received == [
        {
            "sender_id": "UPLOADER",
            "transfer_id": "upload-1",
            "filename": "lecture.zip",
            "direction": "upload",
            "state": "uploading",
            "completed_bytes": 50,
            "total_bytes": 100,
        }
    ]


def test_transfer_status_rejects_invalid_progress() -> None:
    received = []
    peer = SimpleNamespace(on_transfer_status=received.append)
    packet = Packet.from_json(
        MsgType.TRANSFER_STATUS,
        1,
        "UPLOADER",
        {
            "transfer_id": "upload-1",
            "filename": "lecture.zip",
            "direction": "upload",
            "state": "uploading",
            "completed_bytes": 200,
            "total_bytes": 100,
        },
    )

    PeerCLI._handle_transfer_status(peer, packet, ("192.0.2.1", 9001))

    assert received == []


def test_transfer_status_broadcasts_to_every_active_peer() -> None:
    peers = [
        PeerInfo("PEER0001", "192.0.2.1", 9001),
        PeerInfo("PEER0002", "192.0.2.2", 9002),
    ]
    sent = []
    peer = SimpleNamespace(
        transport=SimpleNamespace(
            sender_id="LOCAL001",
            send_unreliable=lambda packet, address: sent.append((packet, address)),
        ),
        peer_table=SimpleNamespace(get_active_peers=lambda **_kwargs: peers),
    )

    PeerCLI.broadcast_transfer_status(peer, "upload-1", "lecture.zip", 50, 100, "uploading")

    assert [address for _packet, address in sent] == [p.address for p in peers]
    assert all(packet.msg_type == MsgType.TRANSFER_STATUS for packet, _address in sent)
    assert all(packet.json_payload()["completed_bytes"] == 50 for packet, _address in sent)
