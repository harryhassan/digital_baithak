"""Decentralized ordered group-chat management over reliable UDP."""

from __future__ import annotations

from dataclasses import dataclass
import threading
import time
from typing import Any, Callable

from src.chat.holdback_queue import SenderFIFOQueue
from src.membership.peer_table import PeerTable
from src.protocol.constants import ACK_TIMEOUT, MAX_RETRIES, MsgType
from src.protocol.packet import Packet
from src.protocol.reliable_udp import ReliableUDPSocket

Message = dict[str, Any]
MessageCallback = Callable[[Message], None]


@dataclass(frozen=True)
class ChatDeliveryReport:
    """Transport acknowledgment results for one group message."""

    chat_seq: int
    sent_peer_ids: tuple[str, ...]
    failed_peer_ids: tuple[str, ...]


class ChatManager:
    """Broadcast chat messages and deliver each sender's stream in FIFO order."""

    def __init__(
        self,
        reliable_socket: ReliableUDPSocket,
        peer_table: PeerTable,
        on_message_delivered: MessageCallback | None = None,
        fifo_queue: SenderFIFOQueue | None = None,
    ) -> None:
        self.reliable_socket = reliable_socket
        self.peer_table = peer_table
        self.on_message_delivered = on_message_delivered
        self.fifo_queue = fifo_queue or SenderFIFOQueue()

        self._lock = threading.RLock()
        self._next_chat_seq = 1
        self.chat_history: list[Message] = []

        self.reliable_socket.register_handler(MsgType.CHAT_MSG, self._handle_chat_packet)
        self.reliable_socket.register_handler(
            MsgType.PRIVATE_MSG, self._handle_private_packet
        )

    @property
    def local_peer_id(self) -> str:
        """Return the sender ID used by the underlying reliable socket."""
        return self.reliable_socket.sender_id

    @property
    def next_chat_seq(self) -> int:
        """Return the application sequence number that will be assigned next."""
        with self._lock:
            return self._next_chat_seq

    def send_message(self, text: str) -> int:
        """Broadcast ``text`` to every active remote peer and return ``chat_seq``."""
        if not isinstance(text, str):
            raise TypeError("chat message text must be a string")

        with self._lock:
            chat_seq = self._next_chat_seq
            self._next_chat_seq += 1

        peers = self.peer_table.get_active_peers(exclude_peer_id=self.local_peer_id)
        sent = 0
        failed: list[str] = []
        for peer in peers:
            packet = Packet.from_json(
                msg_type=MsgType.CHAT_MSG,
                seq_num=0,
                sender_id=self.local_peer_id,
                obj={"chat_seq": chat_seq, "message": text},
            )
            try:
                self.reliable_socket.send_reliable(packet, peer.address)
                sent += 1
            except (OSError, RuntimeError):
                failed.append(peer.peer_id)

        if peers and not sent:
            raise RuntimeError(
                "Could not send the group message to any active peer"
                + (f" ({', '.join(failed)})" if failed else "")
            )

        return chat_seq

    def send_message_with_delivery(self, text: str) -> ChatDeliveryReport:
        """Send one group message and wait for each active peer's transport ACK."""
        if not isinstance(text, str):
            raise TypeError("chat message text must be a string")
        with self._lock:
            chat_seq = self._next_chat_seq
            self._next_chat_seq += 1
        peers = self.peer_table.get_active_peers(exclude_peer_id=self.local_peer_id)
        if not peers:
            raise RuntimeError("No active peers are online; the message was not sent")

        pending: list[tuple[str, int]] = []
        failed: list[str] = []
        for peer in peers:
            packet = Packet.from_json(
                MsgType.CHAT_MSG,
                0,
                self.local_peer_id,
                {"chat_seq": chat_seq, "message": text},
            )
            try:
                seq_num = self.reliable_socket.send_reliable(packet, peer.address)
                pending.append((peer.peer_id, seq_num))
            except (OSError, RuntimeError, ValueError):
                failed.append(peer.peer_id)

        delivered: list[str] = []
        deadline = time.monotonic() + ACK_TIMEOUT * (MAX_RETRIES + 1) + 0.25
        for peer_id, seq_num in pending:
            try:
                acknowledged = self.reliable_socket.wait_for_ack(
                    seq_num,
                    timeout=max(0.0, deadline - time.monotonic()),
                )
            except (OSError, RuntimeError, ValueError):
                acknowledged = False
            (delivered if acknowledged else failed).append(peer_id)
        return ChatDeliveryReport(chat_seq, tuple(delivered), tuple(failed))

    def send_private_message_with_delivery(
        self, peer_id: str, text: str
    ) -> ChatDeliveryReport:
        """Send one private message and wait for the destination's transport ACK."""
        target = next(
            (
                peer
                for peer in self.peer_table.get_active_peers(
                    exclude_peer_id=self.local_peer_id
                )
                if peer.peer_id == peer_id
            ),
            None,
        )
        if target is None:
            raise RuntimeError(f"Peer {peer_id} is no longer online; the message was not sent")
        packet = Packet.from_json(
            MsgType.PRIVATE_MSG,
            0,
            self.local_peer_id,
            {"to_peer_id": peer_id, "text": text},
        )
        try:
            seq_num = self.reliable_socket.send_reliable(packet, target.address)
            acknowledged = self.reliable_socket.wait_for_ack(
                seq_num,
                timeout=ACK_TIMEOUT * (MAX_RETRIES + 1) + 0.25,
            )
        except (OSError, RuntimeError, ValueError):
            acknowledged = False
        sent = (peer_id,) if acknowledged else ()
        failed = () if acknowledged else (peer_id,)
        return ChatDeliveryReport(0, sent, failed)

    def broadcast_message(self, text: str) -> int:
        """Alias for :meth:`send_message` used by CLI-facing callers."""
        return self.send_message(text)

    def send_chat(self, text: str) -> int:
        """Alias for :meth:`send_message` used by chat-facing callers."""
        return self.send_message(text)

    def send_private_message(self, peer_id: str, text: str) -> int:
        """Send a reliable private message only to the addressed active peer."""
        if not peer_id:
            raise ValueError("peer_id must not be empty")
        if not isinstance(text, str):
            raise TypeError("private message text must be a string")

        target = next(
            (
                peer
                for peer in self.peer_table.get_active_peers(
                    exclude_peer_id=self.local_peer_id
                )
                if peer.peer_id == peer_id
            ),
            None,
        )
        if target is None:
            raise ValueError(f"peer is not active: {peer_id}")

        packet = Packet.from_json(
            msg_type=MsgType.PRIVATE_MSG,
            seq_num=0,
            sender_id=self.local_peer_id,
            obj={"to_peer_id": peer_id, "text": text},
        )
        return self.reliable_socket.send_reliable(packet, target.address)

    def send_dm(self, peer_id: str, text: str) -> int:
        """Alias for :meth:`send_private_message` for the ``/dm`` CLI command."""
        return self.send_private_message(peer_id, text)

    def _handle_chat_packet(self, packet: Packet, _addr: tuple[str, int]) -> None:
        """Queue an incoming CHAT_MSG and deliver all newly contiguous messages."""
        try:
            payload = packet.json_payload()
            raw_chat_seq = payload["chat_seq"]
            chat_seq = int(raw_chat_seq)
            if isinstance(raw_chat_seq, bool) or chat_seq < 1:
                return
            if "message" not in payload:
                return
        except (KeyError, TypeError, ValueError):
            return

        message: Message = {
            "sender_id": packet.sender_id,
            "chat_seq": chat_seq,
            "message": payload["message"],
        }
        delivered = self.fifo_queue.add_message(packet.sender_id, chat_seq, message)

        for ordered_message in delivered:
            with self._lock:
                self.chat_history.append(ordered_message)
            if self.on_message_delivered is not None:
                self.on_message_delivered(ordered_message)

    def _handle_private_packet(
        self, packet: Packet, _addr: tuple[str, int]
    ) -> None:
        """Deliver a PRIVATE_MSG only when this peer is its destination."""
        try:
            payload = packet.json_payload()
            if payload.get("to_peer_id") != self.local_peer_id:
                return
            text = payload["text"]
            if not isinstance(text, str) or not text:
                return
        except (KeyError, TypeError, ValueError):
            return

        message: Message = {
            "sender_id": packet.sender_id,
            "to_peer_id": self.local_peer_id,
            "text": text,
            "private": True,
        }
        with self._lock:
            self.chat_history.append(message)
        if self.on_message_delivered is not None:
            self.on_message_delivered(message)

    def get_history(self) -> list[Message]:
        """Return a snapshot of ordered messages delivered to the UI."""
        with self._lock:
            return list(self.chat_history)
