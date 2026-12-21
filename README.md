# 🔥 Digital Baithak

<p align="center">
  <strong>A fireside LAN chat and peer-to-peer file sharing app</strong><br>
  <sub>One community • private conversations • distributed files • Windows desktop</sub>
</p>

<p align="center">
  <a href="digital_baithak_c/README.md">Windows C app</a> &nbsp; ◆ &nbsp;
  <a href="#run-the-python-gui">Python GUI + download</a> &nbsp; ◆ &nbsp;
  <a href="digital_baithak_c/docs/protocol.md">C protocol</a> &nbsp; ◆ &nbsp;
  <a href="docs/se/SRS.md">Project requirements</a>
</p>

<p align="center">
  <img alt="C11" src="https://img.shields.io/badge/C11-native-blue?style=for-the-badge">
  <img alt="Windows" src="https://img.shields.io/badge/Windows-desktop-1687d9?style=for-the-badge&logo=windows">
  <img alt="LAN peer to peer" src="https://img.shields.io/badge/network-LAN%20P2P-31a86b?style=for-the-badge">
  <img alt="UDP" src="https://img.shields.io/badge/transport-UDP-34495e?style=for-the-badge">
</p>

---

## ✨ The project in a glance

Digital Baithak has **two implementations**. The **Python application came first**. The later **C11 Windows application** adds the native animated interface and a compact protocol while keeping peer-to-peer chat and file sharing.

| | **C11 Windows app — current** | **Python app — earlier** |
|---|---|---|
| User interface | Native Win32 fireside GUI and terminal (`--cli`) | Terminal CLI and PySide6 GUI |
| Network | UDP over a shared LAN | UDP over a shared LAN |
| Peer identity | 1-byte numeric ID; up to 255 peers | 8-character text ID |
| Packet header | 8 bytes | 20 bytes |
| Chat | Group and one-to-one | Group and one-to-one |
| Files | Chunked, hashed, distributed | Chunked, hashed, replicated |
| Main guide | [C build and run guide](digital_baithak_c/README.md) | [Python quickstart](#python-reference-version) |

<p><u>Python and C apps use different wire protocols.</u> They cannot join the same chat session.</p>

## 🪵 What you can do

- **Find peers** on the same reachable local network. Each participant appears by their chosen display name.
- **Chat** in the shared Fireside or open a direct conversation with one person.
- **Share files** using the file picker or drag and drop. Other peers browse and download announced files.
- **Watch the room** update as people join or leave. The animated fire scene shows the people in the selected conversation.
- **Verify transfers** using SHA-256 hashes for chunks and complete files.

```mermaid
flowchart LR
    A[Choose a display name] --> B[Discover LAN peers]
    B --> C{Choose conversation}
    C -->|Fireside| D[Group chat]
    C -->|Person| E[Private chat]
    B --> F[Share file]
    F --> G[Split into chunks]
    G --> H[Place chunks on peers]
    H --> I[Verify and download]
```

## 🚀 Run the Windows app

### Use the ready-to-run executable

1. Download [`DigitalBaithak.exe`](digital_baithak_c/release/DigitalBaithak.exe).
2. Run it on each Windows computer connected to the same reachable LAN.
3. Enter a display name and approve the Windows Firewall prompt.
4. Select **The Fireside** for group chat, or select a person for a direct conversation.

> **Network note:** This app is LAN-only. Guest Wi-Fi isolation, VPN settings, or firewall rules can block peer traffic. It does not provide internet relays or NAT traversal.

### Build from source

Install Visual Studio Community 2026 (or Build Tools 2026) with **Desktop development with C++**, MSVC, CMake, and the Windows SDK. Open **Developer PowerShell for VS 2026** in `digital_baithak_c`:

```powershell
cmake -S . -B build -G "Visual Studio 18 2026" -A x64
cmake --build build --config Release
ctest --test-dir build -C Release --output-on-failure
./build/Release/digital_baithak.exe
```

Visual Studio 2022 users can replace the generator with `"Visual Studio 17 2022"`. On Windows PowerShell, run the executable as `build\Release\digital_baithak.exe`.

See the [C README](digital_baithak_c/README.md) for startup options, firewall recovery, sharing steps, and limits.

### Run the C app in a terminal (`--cli`)

The same C executable supports an interactive terminal mode via `--cli` (no GUI window opens). Use `$exe = '.\digital_baithak_c\build\Release\digital_baithak.exe'` for a local VS 2026 build, or `$exe = '.\digital_baithak_c\release\DigitalBaithak.exe'` for the prebuilt executable.

1. **Create two distinct 2 MiB sample files per peer** (run once from the repository root in PowerShell):

   ```powershell
   $demo = Join-Path (Get-Location) 'shared\cli-demo'
   New-Item -ItemType Directory -Force -Path (Join-Path $demo 'downloads') | Out-Null
   foreach ($peer in 1..4) {
       $dir = Join-Path $demo "peer$peer"
       New-Item -ItemType Directory -Force -Path $dir | Out-Null
       foreach ($file in 1..2) {
           $bytes = [byte[]]::new(2MB)
           $bytes[0] = [byte]$peer
           $bytes[1] = [byte]$file
           $bytes[-1] = [byte](10 * $peer + $file)
           [System.IO.File]::WriteAllBytes((Join-Path $dir "peer$peer-file$file.bin"), $bytes)
       }
   }
   ```

2. **Start four C peers** (one PowerShell window per peer; adjust `$repo` and `$exe` as needed):

   ```powershell
   # Terminal 1 — Peer1 (bootstrap)
   $repo = (Get-Location).Path
   $exe = Join-Path $repo 'digital_baithak_c\build\Release\digital_baithak.exe'
   & $exe --cli --name Peer1 --port 9001 --shared-dir "$repo\shared\cli-demo\peer1"

   # Terminal 2 — Peer2
   & $exe --cli --name Peer2 --port 9002 --bootstrap 127.0.0.1:9001 --shared-dir "$repo\shared\cli-demo\peer2"

   # Terminal 3 — Peer3
   & $exe --cli --name Peer3 --port 9003 --bootstrap 127.0.0.1:9001 --shared-dir "$repo\shared\cli-demo\peer3"

   # Terminal 4 — Peer4
   & $exe --cli --name Peer4 --port 9004 --bootstrap 127.0.0.1:9001 --shared-dir "$repo\shared\cli-demo\peer4"
   ```

   For separate computers on the same LAN, replace `127.0.0.1:9001` with the first computer's LAN IP and port (for example, `192.168.1.20:9001`) and allow inbound/outbound UDP in Windows Firewall.

3. **Interactive C CLI commands:**

   ```text
   /help
   /status
   /peers
   Hello from Peer1!
   /dm <peer_id> A private message
   /share C:\path\to\digital_baithak\shared\cli-demo\peer1\peer1-file1.bin
   /files
   /download <file_id> C:\path\to\digital_baithak\shared\cli-demo\downloads\peer1-file1.bin
   /leave
   ```

   Plain text sends an ordered group message. Wait until `/peers` shows all expected peers before sharing: with **two peers**, each 64 KiB chunk has one balanced copy (downloadable while both stay online); with **three or more peers** (four for the demo), each chunk gets two distinct replicas for single-peer failure recovery.

4. **Mid-download failover demo:** Share a larger file between **20–40 MiB** (keeping it safely below the C protocol's ~58 MiB single-datagram manifest ceiling), start `/download` on another peer, then close one replica holder mid-transfer. The downloader requests missing chunks from surviving replicas and verifies the reconstructed file with SHA-256.

## 📡 How peer sharing works

```text
JOIN + heartbeats  →  peer list and names  →  group / direct messages
Share file         →  64 KiB chunks        →  SHA-256 verification
                   →  rendezvous placement →  peer chunk storage
Download           →  request chunks       →  rebuild and verify file
```

The C app assigns one balanced copy of each chunk when exactly two peers participate. With three or more peers, it places two distinct copies for recovery. Each packet uses a compact 8-byte header. See the [wire format and message flows](digital_baithak_c/docs/protocol.md).

## 🗂️ Repository map

```text
digital_baithak/
├── digital_baithak_c/       Current native Windows C app
│   ├── src/                 GUI, UDP, membership, chat, protocol, storage
│   ├── tests/               C protocol, discovery, chat, and file tests
│   ├── docs/                Protocol and implementation notes
│   └── release/             Windows executable
├── src/                     Earlier Python implementation
├── tests/                   Python test suite
├── scripts/                 Python demo and benchmark runners
└── docs/                    Requirements, architecture, and course reports
```

## 🧪 Verification

The C project defines tests for packet handling, storage, networking, discovery, two-peer sharing, and replicated transfer recovery. The implementation report records the last measured run and its scope: tests use local UDP peers on one Windows machine. They do **not** prove behavior across separate laptops or every Wi-Fi/router configuration.

The earlier Python test suite covers protocol and discovery, ordered chat, distributed storage, and fault-tolerant downloads. See the [Python testing instructions](#python-reference-version).

## 🐍 Python reference version

The Python implementation was the **previous version** and remains in the repository as a runnable CLI, GUI, and reference design. It uses Python 3.11+, a 20-byte header, modular protocol/membership/chat/storage/transfer packages, and a PySide6 desktop interface.

Run it from the repository root:

```powershell
python -m pip install pytest
python -m src.cli.app --port 9001 --name Peer1 --shared-dir .\shared\peer1
```

Run the Python tests:

```powershell
python -m pytest -v
```

### Run four Python peers on one laptop

Open four PowerShell windows in the repository root. Use a different UDP port
and shared directory for each process:

```powershell
python -m src.cli.app --port 9001 --name Peer1 --shared-dir .\shared\peer1
python -m src.cli.app --port 9002 --name Peer2 --shared-dir .\shared\peer2
python -m src.cli.app --port 9003 --name Peer3 --shared-dir .\shared\peer3
python -m src.cli.app --port 9004 --name Peer4 --shared-dir .\shared\peer4
```

Wait for membership to settle, then check `/peers`. Sharing works with two or
more Python peers. With exactly two peers, chunks have one balanced copy each,
so the file can be downloaded while both peers are online but has no extra
copy for recovery. Keep at least three peers online for two replicas per chunk
while keeping the complete file off every single peer. On each participant,
share two different files of at least 2 MiB with
`/share "C:\\path\\to\\file.bin"`. Use `/files` to see announced
files and `/download <file_id> "C:\\path\\to\\received.bin"` on another peer.
For computers on a physical LAN, open inbound UDP for the chosen ports in
Windows Firewall and allow outbound UDP; all machines must be on a LAN that
permits peer-to-peer traffic. This project has no relay or NAT traversal.

### Run the Python GUI

Download the ready-to-run [Windows Python GUI executable](python_release/DigitalBaithakPython.exe).
It is a standalone Windows x64 build and does not require Python or Conda on
the computer running it. Start a separate copy for each peer and assign each
copy a different UDP port. The executable is also available at
`python_release/DigitalBaithakPython.exe` in this repository.

The PySide6 GUI reuses the Python peer backend and has its own interface. In
the Conda environment where PySide6 is installed, run:

```powershell
conda activate cn
python -m pip install -r requirements-gui.txt
python -m src.gui.app --port 9001 --name Peer1 --shared-dir .\shared\peer1
```

Start another copy in a separate terminal with port `9002` and a different
name/shared directory. The GUI supports group and direct chat, peer status,
file sharing, and downloads. With two peers it uses one balanced chunk copy;
with three or more peers it places two copies for recovery. It uses the Python
20-byte DBP header, so it communicates with Python peers but not the C app,
which has a separate 8-byte protocol. PySide6 must be installed into the same
Python environment used to launch the GUI.

Build a standalone Windows executable from the same Conda environment:

```powershell
conda activate cn
python -m pip install -r requirements-build.txt
.\scripts\build_python_gui.ps1
.\dist\DigitalBaithakPython.exe --port 9001 --name Peer1 --shared-dir .\shared\peer1
```

The executable is a one-file GUI build; use a separate port for each copy.
The standalone Windows file is `dist\DigitalBaithakPython.exe`; run it directly
or from PowerShell with a different port and shared folder for each peer. It
bundles Python and PySide6, so recipient Windows x64 PCs do not need a separate
Python installation. To make or update the EXE, use the commands above; build
output under `dist/` is ignored by Git, while the script and dependency files
are tracked so the executable can be rebuilt locally. This GUI/EXE connects to
Python peers only; the C GUI uses a separate wire protocol. The committed
download is rebuilt from the Python source; rebuild it with the commands above
after changing the application.

The GUI reports message delivery acknowledgments, shows file upload progress,
and notifies connected peers when an upload starts, advances, completes, or
fails. A peer that leaves during upload is removed from the placement set and
the sender retries with the remaining peers. If fewer than two distinct peers
remain, the upload stops and the incomplete new manifest is discarded. With
exactly two peers, each chunk has one copy; both must remain online for the
file to stay downloadable. Three or more peers allow two copies per chunk.

Browse the [Python source](src/), [protocol specification](docs/cn_report/PROTOCOL_SPEC.md), [architecture](docs/se/ARCHITECTURE_4PLUS1.md), and [requirements](docs/se/SRS.md).

## 🧭 More project material

- [C implementation report and test scope](digital_baithak_c/docs/implementation-report.md)
- [C packet format and transfer flow](digital_baithak_c/docs/protocol.md)
- [Python benchmark report](docs/cn_report/BENCHMARKS.md)
- [Architecture decisions](docs/se/ADR/)
- [Mermaid diagrams](docs/se/diagrams/)

<p align="center"><sub>Digital Baithak — a shared fire, a shared chat, and files distributed across peers.</sub></p>
