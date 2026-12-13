# Digital Baithak

Digital Baithak is a peer-to-peer group chat and distributed file-sharing project with two independent implementations. The **C11 Windows application** provides a native graphical interface; the **Python implementation** provides a command-line interface and the original reference implementation. Each version runs as its own network and uses its own wire protocol, so Python and C peers cannot communicate with one another.

## C11 Windows application (featured version)

The C version is a standalone native Windows GUI built with C11, Win32, and Winsock. It includes LAN peer discovery, group chat and direct messages, file sharing, chunked replicated storage, and SHA-256 verification. It uses a compact 8-byte protocol header that is separate from the Python version's protocol.

- [Download the Windows executable](https://github.com/harryhassan/digital_baithak/raw/refs/heads/main/digital_baithak_c/release/DigitalBaithak.exe)
- [Browse the C source code](https://github.com/harryhassan/digital_baithak/tree/main/digital_baithak_c/src)
- [C version build and usage guide](digital_baithak_c/README.md)
- [C protocol notes](digital_baithak_c/docs/protocol.md)

The executable is a prebuilt Windows release. To build from source, use CMake with Visual Studio 2022 and the Windows SDK; see the C version guide for details.

## Python implementation

The Python version is the command-line implementation at the repository root (`src/`). It uses Python 3.11+ and a 20-byte big-endian protocol header (`!BBHII8s`). Features include reliable UDP transport, peer discovery, ordered group chat, private messages, distributed 64 KiB file chunks, replication, and fault-tolerant downloads.

- [Browse the Python source code](https://github.com/harryhassan/digital_baithak/tree/main/src)
- [Python setup and usage](#python-quickstart)
- [Project requirements](docs/se/SRS.md)

## Python quickstart

Requires Python 3.11+; install `pytest` only if you want to run the tests.

```bash
git clone https://github.com/harryhassan/digital_baithak.git
cd digital_baithak
python -m src.cli.app --port 9001 --name Peer1 --shared-dir ./shared/peer1
```

Start additional peers on different ports. On a shared LAN they discover each other by UDP broadcast; alternatively, pass `--bootstrap 127.0.0.1:9001` to a joining peer. Type `/help` in the CLI to see commands for sharing, downloading, listing peers, and private messages.

Run the Python test suite with:

```bash
python -m pytest -v
```

## Project documentation

- [Software requirements](docs/se/SRS.md)
- [Architecture](docs/se/ARCHITECTURE_4PLUS1.md)
- [Python wire protocol](docs/cn_report/PROTOCOL_SPEC.md)
- [C implementation report](digital_baithak_c/docs/implementation-report.md)
- [C test/build configuration](digital_baithak_c/CMakeLists.txt)
