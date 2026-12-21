# Digital Baithak C

<p align="center">
  <strong>Native Windows LAN chat with an animated fireside room</strong><br>
  <sub>Group chat • direct messages • distributed file sharing</sub>
</p>

---

## ✨ Features

- Native Win32 chat interface, animated fire, and one character per person in the active conversation.
- LAN peer discovery with display names, online status, and join/leave notices.
- Fireside group chat and one-to-one private messages.
- File picker and drag-and-drop sharing, chunk replication, downloads, and SHA-256 checks.
- Compact 8-byte protocol header and one-byte peer IDs, up to 255 peers.

## 🚀 Run

### Ready-to-run executable

Run [`release/DigitalBaithak.exe`](release/DigitalBaithak.exe) on each Windows computer on the same reachable LAN. Enter a display name and allow the Windows Firewall prompt. Select **The Fireside** for group messages or a person for a direct conversation.

If the firewall prompt was denied, run as administrator:

```powershell
DigitalBaithak.exe --allow-network
```

The app uses LAN UDP only. Wi-Fi client isolation, VPNs, or firewall policy can prevent peers from reaching each other. Internet-wide connections are not supported.

### Build and test

Install Visual Studio 2026 (or Visual Studio 2022) Build Tools with **Desktop development with C++**, CMake, and the Windows SDK. In Developer PowerShell, run:

```powershell
cmake -S . -B build -G "Visual Studio 18 2026" -A x64
cmake --build build --config Release
ctest --test-dir build -C Release --output-on-failure
```

Visual Studio 2022 users can replace the generator with `"Visual Studio 17 2022"`.

Optional GUI startup arguments:

```powershell
build\Release\digital_baithak.exe --name Alice --port 9001
build\Release\digital_baithak.exe --name Bob --port 9002 --bootstrap 192.168.1.20:9001
```

### Run in a terminal (`--cli`)

Pass `--cli` to run in the terminal instead of opening the native window (each peer needs its own terminal and UDP port):

```powershell
build\Release\digital_baithak.exe --cli --name Alice --port 9001 --shared-dir .\shared\peer1
build\Release\digital_baithak.exe --cli --name Bob --port 9002 --bootstrap 127.0.0.1:9001 --shared-dir .\shared\peer2
```

Use `/help`, `/status`, `/peers`, `/share <file>`, `/files`, `/download <file_id> <destination>`, `/dm <peer_id> <text>`, and `/leave`. Plain text sends an ordered group message. You can substitute `release\DigitalBaithak.exe` for the prebuilt executable. For the full four-peer walkthrough, sample-file generation, and failover demo steps, see the [root README](../README.md#run-the-c-app-in-a-terminal---cli).

## 📎 Share and download files

1. Keep at least one other peer online.
2. Click **Share file** or drag a file into the app.
3. On another peer, click **Files**, select the announced file, and download it.
4. Find the result in `shared` beside the executable.

If a share fails partway through, the app clears that attempt's local partial
manifest and chunk cache so you can retry after peers reconnect. A failed
attempt may already have announced the manifest to other peers; they accept a
repeat announcement for the same file. Keep enough peers online for the
replication mode you need: with two peers each chunk has one copy, while three
or more peers allow two distinct copies.

Files split into 64 KiB chunks. With two peers, each chunk gets one balanced replica. With three or more peers, each chunk gets two distinct replicas. Chunks stay in `chunks` while the client runs and are deleted on clean exit.

## 📡 Protocol and diagrams

- [C wire protocol and operation flows](docs/protocol.md)
- [Implementation report and verification scope](docs/implementation-report.md)
- [Mermaid diagram source files](diagrams/)

Every packet uses an 8-byte header. Control messages use JSON; chunk data uses binary fragment metadata. SHA-256 checks each chunk and the reconstructed file. The complete manifest fits in one datagram, so practical file size is about 58 MiB.

## 🧪 Tests

Six CTest targets cover packet validation, chunk storage, chat and membership, simultaneous discovery, two-peer file sharing, and replicated recovery after peer loss. Tests run local UDP peers on one Windows machine. They do not establish connectivity across physical laptops or all router configurations.

## ⚠️ Current limits

- LAN only; no relay, NAT traversal, encryption, or peer authentication.
- Up to 255 numeric peer IDs per session.
- A complete manifest is sent in one datagram, so files larger than about 58 MiB
  cannot currently be announced.
- No congestion control or protection against malicious peers.

<p align="center"><sub>See the repository <a href="../README.md">main README</a> for the earlier Python implementation and full project map.</sub></p>
