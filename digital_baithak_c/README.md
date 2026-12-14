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

On first launch, approve the Windows permission prompt. The app adds an inbound UDP rule for ports 9001–9010, limited to your local subnet. Discovery uses each adapter’s subnet broadcast and briefly probes small subnets when Wi-Fi drops broadcasts. If you declined permission, run `DigitalBaithak.exe --allow-network` as administrator to retry. Both laptops must share a reachable LAN; router client isolation blocks peer traffic. Internet-wide connectivity is not supported.

The peer list supports 255 IDs; `00` means unassigned. People search by display name in the left panel. Click a name for direct chat or **The Fireside** for group chat. No group creation exists. Share files by clicking **Share file** or dragging files into the window. One other peer is enough: with two peers, each chunk gets one balanced copy; with three or more peers, each chunk gets two copies. On another laptop, click **Files**, select an announced file, then **Download to shared folder**. The app reconstructs it in `shared` beside the executable; replica chunks stay under `chunks` beside the executable.

## Storage and protocol

Files split into 64 KiB chunks, then into UDP-sized fragments. SHA-256 verifies each chunk and the completed file. Rendezvous scores rank candidate peers; chunks get one balanced replica with two peers, or two distinct replicas with three or more. Downloads try planned holders and search current peers if needed. Per-client chunk files live in `chunks\peer_<id>_<process>` and are deleted on clean exit.

Packet format, message types, and operation flows: [docs/protocol.md](docs/protocol.md). Design, tests, measured timings, and limits: [docs/implementation-report.md](docs/implementation-report.md).

## Test

`test_network` covers ID assignment, two-way group and direct messages, late-join ordering, and leave notification. `test_discovery` starts two unassigned peers together and checks unique IDs and mutual visibility. `test_two_peer_file` shares, balances, downloads, and hash-checks a file between two peers. `test_transfer` starts four local UDP peers, shares eight 2 MiB files, checks two replicas and chunk cleanup, then removes one peer during a multi-source download and verifies the output hash and bytes.
