"""Regression tests for Python GUI chat rendering and file-list refresh."""

from __future__ import annotations

import json
import os
import time
from types import SimpleNamespace

import pytest

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")
pytest.importorskip("PySide6")

from PySide6.QtWidgets import QApplication

import src.gui.app as gui_app


class FakeChat:
    def __init__(self) -> None:
        self.on_message_delivered = None
        self.group_messages: list[str] = []
        self.private_messages: list[tuple[str, str]] = []

    def send_message(self, text: str) -> None:
        self.group_messages.append(text)

    def send_message_with_delivery(self, text: str):
        from types import SimpleNamespace

        self.group_messages.append(text)
        return SimpleNamespace(chat_seq=1, sent_peer_ids=("REMOTE01",), failed_peer_ids=())

    def send_private_message(self, peer_id: str, text: str) -> None:
        self.private_messages.append((peer_id, text))


class FakePeerCLI:
    def __init__(self, **_kwargs) -> None:
        self.transport = SimpleNamespace(sender_id="LOCAL001", port=9001)
        self.peer_table = SimpleNamespace(
            get_active_peers=lambda **_kwargs: [
                SimpleNamespace(peer_id="REMOTE01", display_name="Remote")
            ],
            get_peer=lambda _peer_id: None,
        )
        self.registry = SimpleNamespace(
            to_json=lambda: json.dumps(
                {
                    "manifests": [
                        {
                            "file_id": "a" * 64,
                            "filename": "sample.bin",
                            "size": 123,
                        }
                    ]
                }
            )
        )
        self.chat = FakeChat()
        self.commands = SimpleNamespace(on_share_progress=None)

    def broadcast_transfer_status(self, *_args) -> None:
        pass

    def start(self) -> None:
        pass

    def stop(self) -> None:
        pass


@pytest.fixture(scope="module")
def qapp():
    return QApplication.instance() or QApplication([])


def test_default_shared_directory_is_in_user_profile(monkeypatch, tmp_path) -> None:
    monkeypatch.setattr(gui_app.Path, "home", lambda: tmp_path)

    assert gui_app.default_shared_dir(9017) == (
        tmp_path / "DigitalBaithak" / "shared" / "peer_9017"
    )


def test_gui_renders_group_chat_and_refreshes_manifest_list(qapp, monkeypatch) -> None:
    monkeypatch.setattr(gui_app, "PeerCLI", FakePeerCLI)
    window = gui_app.DigitalBaithakWindow(
        port=9001,
        name="Test peer",
        bootstrap=None,
        shared_dir=".",
    )
    window._refresh_timer.stop()
    try:
        window._refresh_state()
        assert window.file_list.count() == 1
        assert "sample.bin" in window.file_list.item(0).text()
        assert "123 bytes" in window.file_list.item(0).text()

        window._receive_message(
            {"sender_id": "PEER0001", "chat_seq": 1, "message": "Hello group"}
        )
        assert "Hello group" in window.chat_view.toPlainText()

        window.message_input.setText("Reply to everyone")
        window._send_message()
        deadline = time.monotonic() + 1
        while not window.peer.chat.group_messages and time.monotonic() < deadline:
            qapp.processEvents()
            time.sleep(0.005)
        assert window.peer.chat.group_messages == ["Reply to everyone"]
        assert "Reply to everyone" in window.chat_view.toPlainText()

        window._update_upload_progress("transfer-1", "large.bin", 50, 100, "uploading")
        assert window.upload_progress.value() == 50
        assert not window.upload_progress.isHidden()

        window._update_remote_transfer(
            {
                "sender_id": "REMOTE01",
                "transfer_id": "transfer-2",
                "filename": "remote.zip",
                "state": "uploading",
                "completed_bytes": 50,
                "total_bytes": 100,
            }
        )
        assert "REMOTE01 is uploading remote.zip (50%)" in window.remote_activity_label.text()
    finally:
        window.close()
