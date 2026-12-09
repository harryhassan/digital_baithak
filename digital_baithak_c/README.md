# Digital Baithak C

Windows C11 peer chat and LAN file sharing. One executable includes the animated fireside interface, group chat, direct messages, peer list, file sharing, chunk storage, and downloads.

## Build

Install Visual Studio 2022 Build Tools with **Desktop development with C++**, CMake, and Windows SDK. In Developer PowerShell:

```powershell
cmake -S . -B build -G "Visual Studio 17 2022" -A x64
cmake --build build --config Release
ctest --test-dir build -C Release --output-on-failure
```

Prebuilt Windows x64 app: [release/DigitalBaithak.exe](release/DigitalBaithak.exe). It has no external assets or DLLs; peers can run that executable directly. CMake also creates four test executables.

## Join peers on one LAN

Start one executable per person. Name prompt opens at startup. Set a known peer as bootstrap for easier discovery:

```powershell
build\Release\digital_baithak.exe --name Alice --port 9001
build\Release\digital_baithak.exe --name Bob --port 9002 --bootstrap 192.168.1.20:9001
```

Replace the address with Alice’s LAN IP. Both laptops must share a reachable LAN and allow inbound UDP. In Administrator PowerShell on both laptops, run:

```powershell
New-NetFirewallRule -DisplayName "Digital Baithak UDP" -Direction Inbound -Protocol UDP -LocalPort 9001-9010 -Action Allow -Profile Private
```

Peers also discover each other by LAN broadcast on ports 9001–9010. If discovery fails, use `--bootstrap <other-laptop-LAN-IP>:9001`. Internet-wide connectivity is not supported.

The peer list supports 255 IDs; `00` means unassigned. People search by display name in the left panel. Click a name for direct chat or **The Fireside** for group chat. No group creation exists. Share files by clicking **Share file** or dragging files into the window. Sharing needs at least three online peers. Use **Files** to browse announced files; download with `/download <file-id> <destination-path>`.

## Storage and protocol

Files split into 64 KiB chunks, then into UDP-sized fragments. SHA-256 verifies each chunk and the completed file. Rendezvous scores rank candidate peers; a load-balancing pass assigns two distinct replicas per chunk. Download requests go to both planned holders and search current peers if a replica disappears. Per-client chunk files live in `chunks\peer_<id>_<process>` and are deleted on clean exit.

Packet format, message types, and operation flows: [docs/protocol.md](docs/protocol.md). Design, tests, measured timings, and limits: [docs/implementation-report.md](docs/implementation-report.md).

## Test

`test_network` covers ID assignment, group and direct messages, late-join ordering, and leave notification. `test_discovery` starts two unassigned peers together and checks unique IDs and mutual visibility. `test_transfer` starts four local UDP peers, shares eight 2 MiB files, checks two replicas and chunk cleanup, then removes one peer during a multi-source download and verifies the output hash and bytes.
