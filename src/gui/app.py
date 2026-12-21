"""PySide6 desktop GUI for the Python Digital Baithak backend."""

from __future__ import annotations

import argparse
from datetime import datetime
import html
import json
from pathlib import Path
import sys
from typing import Callable

from PySide6.QtCore import QObject, QRunnable, QThreadPool, Qt, QTimer, Signal
from PySide6.QtGui import QTextCursor
from PySide6.QtWidgets import (
    QApplication,
    QDialog,
    QDialogButtonBox,
    QFileDialog,
    QFormLayout,
    QHBoxLayout,
    QLabel,
    QLineEdit,
    QListWidget,
    QListWidgetItem,
    QMainWindow,
    QMessageBox,
    QPushButton,
    QProgressBar,
    QSpinBox,
    QSplitter,
    QTextBrowser,
    QVBoxLayout,
    QWidget,
)

from src.chat.chat_manager import Message
from src.cli.app import PeerCLI, _parse_bootstrap
from src.protocol.reliable_udp import Address


class GuiSignals(QObject):
    """Thread-safe bridge from peer worker threads to Qt's UI thread."""

    activity = Signal(str)
    message = Signal(object)
    task_finished = Signal(str, bool, str)
    upload_progress = Signal(str, str, int, int, str)
    remote_transfer = Signal(object)


class GuiOutput:
    """Text stream adapter for PeerCLI's existing status output."""

    def __init__(self, signals: GuiSignals) -> None:
        self._signals = signals
        self._buffer = ""

    def write(self, text: str) -> int:
        self._buffer += text
        while "\n" in self._buffer:
            line, self._buffer = self._buffer.split("\n", 1)
            if line.strip():
                self._signals.activity.emit(line.strip())
        return len(text)

    def flush(self) -> None:
        if self._buffer.strip():
            self._signals.activity.emit(self._buffer.strip())
        self._buffer = ""


class TaskSignals(QObject):
    finished = Signal(str, bool, str)


class GuiTask(QRunnable):
    """Run one blocking file or startup operation outside the GUI thread."""

    def __init__(self, label: str, operation: Callable[[], object]) -> None:
        super().__init__()
        self.label = label
        self.operation = operation
        self.signals = TaskSignals()

    def run(self) -> None:
        try:
            result = self.operation()
            detail = str(result) if result is not None else ""
            self.signals.finished.emit(self.label, True, detail)
        except Exception as exc:  # Surface backend errors in the GUI status bar.
            self.signals.finished.emit(self.label, False, str(exc))


class PeerSetupDialog(QDialog):
    """Small first-run form, especially useful for launching several peers."""

    def __init__(self, port: int, shared_dir: str) -> None:
        super().__init__()
        self.setWindowTitle("Set up this Digital Baithak peer")
        self.setMinimumWidth(520)
        layout = QVBoxLayout(self)
        form = QFormLayout()
        self.name_input = QLineEdit()
        self.name_input.setPlaceholderText("For example: Peer1")
        self.port_input = QSpinBox()
        self.port_input.setRange(1, 65535)
        self.port_input.setValue(port)
        self.shared_input = QLineEdit(str(Path(shared_dir).expanduser()))
        browse = QPushButton("Browse…")
        browse.clicked.connect(self._browse_shared_dir)
        directory_row = QHBoxLayout()
        directory_row.addWidget(self.shared_input, 1)
        directory_row.addWidget(browse)
        form.addRow("Display name", self.name_input)
        form.addRow("UDP port", self.port_input)
        form.addRow("Shared/download folder", directory_row)
        layout.addLayout(form)
        note = QLabel("For multiple peers on one laptop, give each copy a different port.")
        note.setWordWrap(True)
        note.setObjectName("muted")
        layout.addWidget(note)
        buttons = QDialogButtonBox(
            QDialogButtonBox.StandardButton.Ok | QDialogButtonBox.StandardButton.Cancel
        )
        buttons.accepted.connect(self._accept_if_valid)
        buttons.rejected.connect(self.reject)
        layout.addWidget(buttons)

    def _browse_shared_dir(self) -> None:
        directory = QFileDialog.getExistingDirectory(
            self, "Choose shared and download folder", self.shared_input.text()
        )
        if directory:
            self.shared_input.setText(directory)

    def _accept_if_valid(self) -> None:
        if not self.name_input.text().strip():
            QMessageBox.information(self, "Name required", "Enter a display name for this peer.")
            return
        if not self.shared_input.text().strip():
            QMessageBox.information(self, "Folder required", "Choose a shared/download folder.")
            return
        self.accept()


class DigitalBaithakWindow(QMainWindow):
    """Desktop chat, peer list, file sharing and download controls."""

    def __init__(
        self,
        *,
        port: int,
        name: str | None,
        bootstrap: Address | None,
        shared_dir: str | Path,
    ) -> None:
        super().__init__()
        self.setWindowTitle("Digital Baithak · Python")
        self.resize(1180, 760)
        self.setMinimumSize(860, 560)
        self._signals = GuiSignals(self)
        self._signals.activity.connect(self._show_activity)
        self._signals.message.connect(self._receive_message)
        self._signals.task_finished.connect(self._task_finished)
        self._signals.upload_progress.connect(self._update_upload_progress)
        self._signals.remote_transfer.connect(self._update_remote_transfer)
        self._thread_pool = QThreadPool.globalInstance()
        self._timeline: dict[str, list[tuple[str, str, str, bool]]] = {"group": []}
        self._active_route = "group"
        self._known_peer_ids: set[str] = set()
        self._known_files: set[str] = set()
        self._task_busy = False
        self._stopping = False

        self.peer = PeerCLI(
            port=port,
            name=name,
            bootstrap=bootstrap,
            shared_dir=shared_dir,
            output=GuiOutput(self._signals),
        )
        self.peer.chat.on_message_delivered = self._signals.message.emit
        self.peer.on_transfer_status = self._signals.remote_transfer.emit
        self.peer.commands.on_share_progress = self._on_share_progress
        self._remote_uploads: dict[tuple[str, str], dict[str, object]] = {}
        self._remote_transfer_notice = ""

        self._build_ui()
        self._refresh_timer = QTimer(self)
        self._refresh_timer.setInterval(800)
        self._refresh_timer.timeout.connect(self._refresh_state)
        self._refresh_timer.start()
        self._launch_task("Connecting to the local peer group", self.peer.start)

    def _build_ui(self) -> None:
        self.setStyleSheet(
            "QMainWindow, QWidget { background:#101820; color:#e8f0f2; }"
            "QLabel#muted { color:#91a5b0; }"
            "QLabel#title { font-size:22px; font-weight:700; color:#f4f8f8; }"
            "QLabel#section { font-size:12px; font-weight:700; color:#8ba0aa; }"
            "QListWidget, QTextBrowser { background:#17232d; border:1px solid #263946;"
            " border-radius:10px; padding:8px; selection-background-color:#176c70; }"
            "QLineEdit { background:#17232d; border:1px solid #304552; border-radius:9px;"
            " padding:10px; color:#f4f8f8; }"
            "QPushButton { background:#176c70; color:white; border:0; border-radius:9px;"
            " padding:10px 14px; font-weight:600; }"
            "QPushButton:hover { background:#21868a; }"
            "QPushButton:disabled { background:#394a52; color:#9aa8ad; }"
        )

        root = QWidget(self)
        outer = QVBoxLayout(root)
        outer.setContentsMargins(20, 18, 20, 16)
        outer.setSpacing(14)

        heading = QHBoxLayout()
        title_box = QVBoxLayout()
        title = QLabel("Digital Baithak")
        title.setObjectName("title")
        subtitle = QLabel("Python peer · private LAN group")
        subtitle.setObjectName("muted")
        title_box.addWidget(title)
        title_box.addWidget(subtitle)
        self.connection_label = QLabel("Starting…")
        self.connection_label.setObjectName("muted")
        heading.addLayout(title_box)
        heading.addStretch(1)
        heading.addWidget(self.connection_label)
        outer.addLayout(heading)

        split = QSplitter(Qt.Orientation.Horizontal)
        split.setChildrenCollapsible(False)

        peer_panel = QWidget()
        peer_layout = QVBoxLayout(peer_panel)
        peer_layout.setContentsMargins(0, 0, 0, 0)
        peer_layout.addWidget(self._section_label("PEERS"))
        self.peer_list = QListWidget()
        self.peer_list.currentItemChanged.connect(self._peer_selected)
        peer_layout.addWidget(self.peer_list, 1)
        self.identity_label = QLabel("Peer ID: assigning…")
        self.identity_label.setObjectName("muted")
        peer_layout.addWidget(self.identity_label)
        peer_panel.setMinimumWidth(190)

        chat_panel = QWidget()
        chat_layout = QVBoxLayout(chat_panel)
        chat_layout.setContentsMargins(0, 0, 0, 0)
        chat_top = QHBoxLayout()
        self.chat_title = self._section_label("THE GROUP")
        self.share_button = QPushButton("Share files")
        self.share_button.clicked.connect(self._choose_share_files)
        chat_top.addWidget(self.chat_title, 1)
        chat_top.addWidget(self.share_button)
        chat_layout.addLayout(chat_top)
        self.chat_view = QTextBrowser()
        self.chat_view.setReadOnly(True)
        self.chat_view.setPlaceholderText("Messages will appear here when peers join.")
        chat_layout.addWidget(self.chat_view, 1)
        compose = QHBoxLayout()
        self.message_input = QLineEdit()
        self.message_input.setPlaceholderText("Write a message…")
        self.message_input.returnPressed.connect(self._send_message)
        self.send_button = QPushButton("Send")
        self.send_button.clicked.connect(self._send_message)
        compose.addWidget(self.message_input, 1)
        compose.addWidget(self.send_button)
        chat_layout.addLayout(compose)
        chat_panel.setMinimumWidth(400)

        file_panel = QWidget()
        file_layout = QVBoxLayout(file_panel)
        file_layout.setContentsMargins(0, 0, 0, 0)
        file_layout.addWidget(self._section_label("SHARED FILES"))
        self.file_list = QListWidget()
        self.file_list.itemDoubleClicked.connect(lambda _item: self._download_selected())
        file_layout.addWidget(self.file_list, 1)
        self.download_button = QPushButton("Download selected")
        self.download_button.clicked.connect(self._download_selected)
        file_layout.addWidget(self.download_button)
        self.remote_activity_label = QLabel("No peers are uploading.")
        self.remote_activity_label.setObjectName("muted")
        self.remote_activity_label.setWordWrap(True)
        file_layout.addWidget(self.remote_activity_label)
        file_panel.setMinimumWidth(220)

        split.addWidget(peer_panel)
        split.addWidget(chat_panel)
        split.addWidget(file_panel)
        split.setSizes([220, 650, 270])
        outer.addWidget(split, 1)

        self.status_label = QLabel("Starting peer services…")
        self.status_label.setObjectName("muted")
        outer.addWidget(self.status_label)
        self.upload_label = QLabel()
        self.upload_label.setObjectName("muted")
        self.upload_progress = QProgressBar()
        self.upload_progress.setTextVisible(True)
        self.upload_progress.hide()
        outer.addWidget(self.upload_label)
        outer.addWidget(self.upload_progress)
        self.upload_label.hide()
        self.setCentralWidget(root)
        self._add_peer_item("The Group", "group")

    @staticmethod
    def _section_label(text: str) -> QLabel:
        label = QLabel(text)
        label.setObjectName("section")
        return label

    def _add_peer_item(self, label: str, peer_id: str) -> None:
        item = QListWidgetItem(label)
        item.setData(Qt.ItemDataRole.UserRole, peer_id)
        self.peer_list.addItem(item)

    def _launch_task(self, label: str, operation: Callable[[], object]) -> None:
        task = GuiTask(label, operation)
        task.signals.finished.connect(self._task_finished)
        self._thread_pool.start(task)

    def _task_finished(self, label: str, succeeded: bool, detail: str) -> None:
        if label in {"Sharing files", "Downloading file"}:
            self._task_busy = False
            self._set_file_controls_enabled(True)
        if label in {"Sending group message", "Sending private message"}:
            self.status_label.setText(detail or ("Message sent." if succeeded else "Message not sent."))
            if not succeeded:
                QMessageBox.warning(self, "Digital Baithak", f"Message not sent.\n\n{detail}")
            return
        if succeeded:
            self.status_label.setText(detail or f"{label} completed.")
        else:
            self.status_label.setText(f"{label} failed: {detail}")
            QMessageBox.warning(self, "Digital Baithak", f"{label} failed.\n\n{detail}")

    def _set_file_controls_enabled(self, enabled: bool) -> None:
        self.share_button.setEnabled(enabled)
        self.download_button.setEnabled(enabled)

    def _refresh_state(self) -> None:
        self.identity_label.setText(f"Peer ID: {self.peer.transport.sender_id}")
        remotes = sorted(
            self.peer.peer_table.get_active_peers(
                exclude_peer_id=self.peer.transport.sender_id
            ),
            key=lambda peer: ((peer.display_name or peer.peer_id).lower(), peer.peer_id),
        )
        current_ids = {peer.peer_id for peer in remotes}
        if current_ids != self._known_peer_ids:
            selected_route = self._active_route
            self.peer_list.clear()
            self._add_peer_item("The Group", "group")
            for peer in remotes:
                label = f"{peer.display_name or peer.peer_id}  ·  {peer.peer_id}"
                self._add_peer_item(label, peer.peer_id)
            self._known_peer_ids = current_ids
            self._select_route(selected_route)

        self.connection_label.setText(
            f"{len(remotes)} peer{'s' if len(remotes) != 1 else ''} online  ·  UDP {self.peer.transport.port}"
        )
        manifests = json.loads(self.peer.registry.to_json()).get("manifests", [])
        ids = {item["file_id"] for item in manifests}
        if ids != self._known_files:
            self.file_list.clear()
            for manifest in manifests:
                item = QListWidgetItem(
                    f"{manifest['filename']}\n"
                    f"{manifest.get('file_size', manifest.get('size', 0)):,} bytes"
                )
                item.setData(Qt.ItemDataRole.UserRole, manifest["file_id"])
                item.setToolTip(manifest["file_id"])
                self.file_list.addItem(item)
            self._known_files = ids

    def _select_route(self, route: str) -> None:
        self._active_route = route
        for index in range(self.peer_list.count()):
            item = self.peer_list.item(index)
            if item.data(Qt.ItemDataRole.UserRole) == route:
                self.peer_list.setCurrentItem(item)
                return
        self.peer_list.setCurrentRow(0)

    def _peer_selected(
        self, current: QListWidgetItem | None, _previous: QListWidgetItem | None
    ) -> None:
        if current is None:
            return
        route = str(current.data(Qt.ItemDataRole.UserRole) or "group")
        self._active_route = route
        if route == "group":
            self.chat_title.setText("THE GROUP")
        else:
            self.chat_title.setText(f"DIRECT CHAT · {current.text()}")
        self._render_timeline()

    def _render_timeline(self) -> None:
        rendered: list[str] = []
        for sender, text, stamp, own in self._timeline.get(self._active_route, []):
            color = "#75d7c3" if own else "#8eb7ef"
            escaped_sender = html.escape(sender)
            escaped_text = html.escape(text).replace("\n", "<br>")
            escaped_stamp = html.escape(stamp)
            rendered.append(
                f'<div style="margin:8px 2px"><span style="color:{color};font-weight:700">'
                f"{escaped_sender}</span> <span style=\"color:#82949f;font-size:10pt\">"
                f"{escaped_stamp}</span><br><span style=\"color:#e8f0f2\">{escaped_text}</span></div>"
            )
        self.chat_view.setHtml("<br>".join(rendered))
        self.chat_view.moveCursor(QTextCursor.MoveOperation.End)

    def _receive_message(self, message: Message) -> None:
        private = bool(message.get("private"))
        route = str(message.get("sender_id", "peer")) if private else "group"
        text = str(message.get("text", message.get("message", "")))
        self._append_message(route, str(message.get("sender_id", "peer")), text, False)

    def _append_message(self, route: str, sender: str, text: str, own: bool) -> None:
        lines = self._timeline.setdefault(route, [])
        lines.append((sender, text, datetime.now().strftime("%H:%M"), own))
        if route == self._active_route:
            self._render_timeline()

    def _send_message(self) -> None:
        text = self.message_input.text().strip()
        if not text:
            return
        if self._active_route == "group":
            peers = self.peer.peer_table.get_active_peers(
                exclude_peer_id=self.peer.transport.sender_id
            )
            if not peers:
                self.status_label.setText("No peers online; the message was not sent.")
                return
            self._append_message(self._active_route, "You", text, True)
            self.message_input.clear()
            self._launch_task(
                "Sending group message",
                lambda: self._describe_chat_delivery(
                    self.peer.chat.send_message_with_delivery(text)
                ),
            )
            return
        try:
            recipient = self._active_route
            if not any(
                peer.peer_id == recipient
                for peer in self.peer.peer_table.get_active_peers(
                    exclude_peer_id=self.peer.transport.sender_id
                )
            ):
                self.status_label.setText("That peer is offline; the message was not sent.")
                return
        except (OSError, RuntimeError, ValueError) as exc:
            self.status_label.setText(f"Message not sent: {exc}")
            return
        self._append_message(self._active_route, "You", text, True)
        self.message_input.clear()
        self._launch_task(
            "Sending private message",
            lambda: self._describe_chat_delivery(
                self.peer.chat.send_private_message_with_delivery(recipient, text)
            ),
        )

    @staticmethod
    def _describe_chat_delivery(report) -> str:
        sent = len(report.sent_peer_ids)
        total = sent + len(report.failed_peer_ids)
        if not report.failed_peer_ids:
            return f"Message delivered to {sent} peer{'s' if sent != 1 else ''}."
        return (
            f"Message delivered to {sent}/{total} peers; no acknowledgment from "
            + ", ".join(report.failed_peer_ids)
            + "."
        )

    def _on_share_progress(
        self,
        transfer_id: str,
        filename: str,
        completed_bytes: int,
        total_bytes: int,
        state: str,
    ) -> None:
        self._signals.upload_progress.emit(
            transfer_id, filename, completed_bytes, total_bytes, state
        )
        self.peer.broadcast_transfer_status(
            transfer_id,
            filename,
            completed_bytes,
            total_bytes,
            state,
        )

    def _update_upload_progress(
        self,
        _transfer_id: str,
        filename: str,
        completed_bytes: int,
        total_bytes: int,
        state: str,
    ) -> None:
        if state in {"uploading", "retrying"}:
            self.upload_label.setText(
                f"{'Retrying' if state == 'retrying' else 'Uploading'} {filename}"
            )
            self.upload_progress.setRange(0, max(1, total_bytes))
            self.upload_progress.setValue(min(completed_bytes, total_bytes))
            self.upload_progress.setFormat("%p%  ·  %v / %m bytes")
            self.upload_label.show()
            self.upload_progress.show()
            return
        self.upload_label.setText(
            f"{'Shared' if state == 'completed' else 'Upload stopped'}: {filename}"
        )
        self.upload_progress.setRange(0, max(1, total_bytes))
        self.upload_progress.setValue(total_bytes if state == "completed" else completed_bytes)
        self.upload_label.show()
        self.upload_progress.show()
        QTimer.singleShot(6000, self._hide_upload_progress)

    def _hide_upload_progress(self) -> None:
        if not self._task_busy:
            self.upload_label.hide()
            self.upload_progress.hide()

    def _update_remote_transfer(self, transfer: Message) -> None:
        sender_id = str(transfer.get("sender_id", "peer"))
        transfer_id = str(transfer.get("transfer_id", ""))
        key = (sender_id, transfer_id)
        state = str(transfer.get("state", ""))
        if state in {"completed", "failed"}:
            self._remote_uploads.pop(key, None)
            peer = self.peer.peer_table.get_peer(sender_id)
            name = peer.display_name if peer is not None else sender_id
            verb = "finished sharing" if state == "completed" else "could not finish sharing"
            self._remote_transfer_notice = f"{name} {verb} {transfer.get('filename', 'a file')}."
            QTimer.singleShot(6000, self._clear_remote_transfer_notice)
        else:
            self._remote_transfer_notice = ""
            self._remote_uploads[key] = transfer
        lines = []
        for (peer_id, _transfer_id), active in self._remote_uploads.items():
            total = int(active.get("total_bytes", 0))
            completed = int(active.get("completed_bytes", 0))
            percent = int(completed * 100 / total) if total else 0
            peer = self.peer.peer_table.get_peer(peer_id)
            name = peer.display_name if peer is not None else peer_id
            lines.append(
                f"{name} is uploading {active.get('filename', 'a file')} ({percent}%)."
            )
        if self._remote_transfer_notice:
            lines.append(self._remote_transfer_notice)
        self.remote_activity_label.setText("\n".join(lines) if lines else "No peers are uploading.")

    def _clear_remote_transfer_notice(self) -> None:
        self._remote_transfer_notice = ""
        lines = []
        for (peer_id, _transfer_id), active in self._remote_uploads.items():
            total = int(active.get("total_bytes", 0))
            completed = int(active.get("completed_bytes", 0))
            percent = int(completed * 100 / total) if total else 0
            peer = self.peer.peer_table.get_peer(peer_id)
            name = peer.display_name if peer is not None else peer_id
            lines.append(
                f"{name} is uploading {active.get('filename', 'a file')} ({percent}%)."
            )
        self.remote_activity_label.setText("\n".join(lines) if lines else "No peers are uploading.")

    def _choose_share_files(self) -> None:
        paths, _ = QFileDialog.getOpenFileNames(self, "Choose files to share")
        if not paths:
            return
        self._run_file_task(
            "Sharing files",
            lambda: [self.peer.commands._share([path]) for path in paths],
        )

    def _download_selected(self) -> None:
        item = self.file_list.currentItem()
        if item is None:
            QMessageBox.information(self, "Choose a file", "Select a shared file first.")
            return
        file_id = str(item.data(Qt.ItemDataRole.UserRole))
        manifest = self.peer.registry.get_manifest(file_id)
        suggested = manifest.filename if manifest else "download.bin"
        destination, _ = QFileDialog.getSaveFileName(
            self, "Save downloaded file", str(Path(self.peer.shared_dir) / suggested)
        )
        if not destination:
            return
        self._run_file_task(
            "Downloading file",
            lambda: self.peer.commands._download([file_id, destination]),
        )

    def _run_file_task(self, label: str, operation: Callable[[], object]) -> None:
        if self._task_busy:
            return
        self._task_busy = True
        self._set_file_controls_enabled(False)
        self.status_label.setText(f"{label}…")
        self._launch_task(label, operation)

    def _show_activity(self, message: str) -> None:
        self.status_label.setText(message)

    def closeEvent(self, event) -> None:  # noqa: N802 - Qt virtual method name.
        if not self._stopping:
            self._stopping = True
            self._refresh_timer.stop()
            self.peer.stop()
        event.accept()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Digital Baithak Python desktop peer")
    parser.add_argument("--port", type=int, default=9001)
    parser.add_argument("--name", default=None)
    parser.add_argument("--bootstrap", type=_parse_bootstrap, default=None)
    parser.add_argument("--shared-dir", default=None)
    return parser


def default_shared_dir(port: int) -> Path:
    """Return a writable per-peer directory independent of the launch CWD."""
    return Path.home() / "DigitalBaithak" / "shared" / f"peer_{port}"


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if not 1 <= args.port <= 65535:
        raise SystemExit("--port must be in 1..65535")
    if args.shared_dir is None:
        args.shared_dir = str(default_shared_dir(args.port))
    app = QApplication(sys.argv[:1])
    if args.name is None:
        setup = PeerSetupDialog(args.port, args.shared_dir)
        if setup.exec() != QDialog.DialogCode.Accepted:
            return 0
        args.name = setup.name_input.text().strip()
        args.port = setup.port_input.value()
        args.shared_dir = setup.shared_input.text().strip()
    try:
        window = DigitalBaithakWindow(
            port=args.port,
            name=args.name,
            bootstrap=args.bootstrap,
            shared_dir=args.shared_dir,
        )
    except OSError as exc:
        QMessageBox.critical(None, "Could not start peer", str(exc))
        return 2
    window.show()
    return app.exec()


if __name__ == "__main__":
    raise SystemExit(main())
