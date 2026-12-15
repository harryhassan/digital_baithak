"""Regression tests for Python GUI chat rendering and file-list refresh."""

from __future__ import annotations

import json
import os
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

    def send_private_message(self, peer_id: str, text: str) -> None:
        self.private_messages.append((peer_id, text))


class FakePeerCLI:
    def __init__(self, **_kwargs) -> None:
        self.transport = SimpleNamespace(sender_id="LOCAL001", port=9001)
        self.peer_table = SimpleNamespace(get_active_peers=lambda **_kwargs: [])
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
        assert window.peer.chat.group_messages == ["Reply to everyone"]
        assert "Reply to everyone" in window.chat_view.toPlainText()
    finally:
        window.close()
