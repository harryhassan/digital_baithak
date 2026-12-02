"""Decentralized ordered group-chat management over reliable UDP."""

from __future__ import annotations

import threading
from typing import Any, Callable

from src.chat.holdback_queue import SenderFIFOQueue
from src.membership.peer_table import PeerTable
from src.protocol.constants import MsgType
from src.protocol.packet import Packet
from src.protocol.reliable_udp import ReliableUDPSocket

Message = dict[str, Any]
MessageCallback = Callable[[Message], None]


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
        for peer in peers:
            packet = Packet.from_json(
                msg_type=MsgType.CHAT_MSG,
                seq_num=0,
                sender_id=self.local_peer_id,
                obj={"chat_seq": chat_seq, "message": text},
            )
            self.reliable_socket.send_reliable(packet, peer.address)

        return chat_seq

    def broadcast_message(self, text: str) -> int:
        """Alias for :meth:`send_message` used by CLI-facing callers."""
        return self.send_message(text)

    def send_chat(self, text: str) -> int:
        """Alias for :meth:`send_message` used by chat-facing callers."""
        return self.send_message(text)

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

    def get_history(self) -> list[Message]:
        """Return a snapshot of ordered messages delivered to the UI."""
        with self._lock:
            return list(self.chat_history)
