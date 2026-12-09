# Digital Baithak C

One Windows C11 executable: LAN peer chat, direct messages, replicated file sharing, and an animated fireside interface. Uses built-in Win32, Winsock, and BCrypt APIs.

## Build

Use Visual Studio Developer PowerShell with the C workload and CMake:

```powershell
cmake -S . -B build
cmake --build build --config Release
ctest --test-dir build -C Release --output-on-failure
```

Executable: `build\Release\digital_baithak.exe`.

## Join the same LAN

Run the executable on each Windows computer. It prompts each user for a display name. Pass `--name Alice` to skip the prompt. Give each peer a unique name. Peers on separate computers may use the same port; use different ports for multiple peers on one computer:

```powershell
.\build\Release\digital_baithak.exe --name Alice --port 9001
.\build\Release\digital_baithak.exe --name Bob --port 9002 --bootstrap 192.168.1.20:9001
```

Replace `192.168.1.20` with the first computer's LAN address. Allow the app through Windows Firewall. Without `--bootstrap`, peers discover each other by LAN broadcast on ports 9001–9010. Internet-wide connections are not supported; peers must share a LAN or reachable local subnet.

The app creates a random peer ID each run and shows each peer's chosen display name. Click **The Fireside** for the single group chat. Search by name and click a person for a one-to-one chat. Group mode draws one character per online peer, including you; direct mode draws two. Join and leave notices update for everyone as peers appear or time out.

Click **Share file** or drop files onto the chat window to share them. Click **Files** to see announced file IDs. In the message box, `/download <file-id> <destination-path>` downloads a file. Group and direct chats have no group-creation feature.

The wire header is 8 bytes: magic, version, message type, 1-byte peer ID, 2-byte sequence, and 2-byte payload size. Peer table supports 255 peers. Files split into 64 KiB chunks, then UDP-sized fragments; receiver reassembles by byte offset and verifies each chunk and complete file with SHA-256. Rendezvous hashing chooses up to two chunk replicas across online peers. Sender keeps a full local copy. Shared and received chunks are written under `chunks` in a per-client folder. The app deletes that folder when the client exits. Transfer retries use ACKs. This is LAN-only and not encrypted.
