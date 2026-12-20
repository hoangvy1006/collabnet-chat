# CollabNet

[![tests](https://github.com/hoangvy1006/collabnet-chat/actions/workflows/tests.yml/badge.svg)](https://github.com/hoangvy1006/collabnet-chat/actions/workflows/tests.yml)
![Python](https://img.shields.io/badge/python-3.10%2B-blue)
![License: MIT](https://img.shields.io/badge/license-MIT-green)

**English** · [Tiếng Việt](README.vi.md)

An end-to-end encrypted LAN messenger with peer-to-peer file transfer, built on a **reliable transport protocol I wrote from scratch on top of UDP**: QUIC-style independent streams, ACK/SACK, loss recovery and CUBIC / BBR congestion control. No internet, no third-party servers, no frameworks: plain Python `asyncio` on the back end and vanilla JavaScript in the browser.

![CollabNet group chat with replies, reactions, a pinned message and read receipts](docs/screenshot-light.jpg)

## Highlights

- **Custom transport over UDP.** Every chat message travels on its own stream, so a lost packet or a 500 MB file in flight never blocks other messages (no head-of-line blocking). Includes packet framing, selective ACKs, retransmission, flow control, keep-alives and two congestion controllers (CUBIC and BBR).
- **Security by default.** X25519 key exchange → HKDF → AES-256-GCM on every datagram. Server and clients have Ed25519 identities; clients pin the server key on first use (TOFU) to detect man-in-the-middle attacks. Passwords are stored as salted PBKDF2 hashes.
- **Peer-to-peer files.** File bytes go directly between clients over the same encrypted transport; the server only introduces peers and never sees file contents. SHA-256 is verified on arrival, and files for offline users wait in the sender's outbox.
- **Messenger features** (inspired by Zalo, a popular Vietnamese chat app): replies with quotes, emoji reactions, unsend within 24 h, pinned messages, forwarding, typing indicators, delivered / seen receipts, "last seen" status, user-created groups with owner permissions, accent-insensitive message search, `@mentions`, and an image viewer.
- **Zero-dependency web UI.** A small HTTP/1.1 server written directly on `asyncio` serves the UI, a JSON API and Server-Sent Events. Light and dark themes, works on mobile.
- **Tested.** 70+ automated tests, including end-to-end scenarios over a simulated lossy link, run in CI on every push.

## Architecture

```
 Browser ──HTTP + SSE──▶ Client agent (Python) ──encrypted UDP :9000──▶ Server (Python)
 frontend/   127.0.0.1    backend/client             │                    backend/server
                                                     └── encrypted UDP, peer-to-peer ──▶ other client (files)
```

![Architecture diagram](docs/arch.png)

| Component | Port | Role |
|---|---|---|
| Server | TCP + UDP **9000** | TCP `HELLO` handshake, authentication, presence, message routing, history, groups |
| LAN beacon | UDP **9998** | Broadcasts the server address every 2 s so clients can discover it |
| Client ↔ client | UDP, random port | Peer-to-peer file transfer |
| Web UI | TCP **8080** (one per client) | Local HTTP + Server-Sent Events, bound to `127.0.0.1` only |

More detail: [backend/common/protocol.py](backend/common/protocol.py) documents every application message, and [docs/](docs/) has sequence diagrams for [login](docs/seq_login.png), [messaging](docs/seq_msg.png) and [file transfer](docs/seq_file.png), plus a [Wireshark guide](docs/wireshark_filters.md) for inspecting the protocol on the wire.

### Congestion control under packet loss

Goodput for a 2 MB transfer on a simulated link with 20 ms RTT (`docs/benchmark.py`). Loss-based CUBIC collapses as random loss grows, while model-based BBR keeps most of its throughput:

![CUBIC vs BBR throughput](docs/bench.png)

| Packet loss | CUBIC | BBR |
|---|---|---|
| 0 % | 40.8 Mbps | 37.5 Mbps |
| 1 % | 5.2 Mbps | 21.0 Mbps |
| 3 % | 2.4 Mbps | 16.0 Mbps |
| 5 % | 1.5 Mbps | 13.4 Mbps |

Numbers come from loopback on one Windows laptop, so treat them as relative, not absolute. Re-run with `python docs/benchmark.py` and redraw the chart with `python docs/benchmark.py --plot`.

> **A bug worth mentioning.** BBR used to stall at ~0.5 Mbps on Windows. asyncio timers there fire up to ~15 ms late, but the pacer only credited 2 ms of lateness, so each timer tick released about one packet. BBR then measured that artificially low delivery rate as the bottleneck bandwidth and locked itself in. Pacing now credits up to one timer tick (`PACING_MAX_CREDIT`), and `test_pacing_with_coarse_timer` reproduces Windows-style timers on any OS so CI catches a regression.

## Project structure

```
collabnet-chat/
├── backend/                 Python code; run every command from here
│   ├── server/              central server: auth, presence, routing, history, groups, reactions…
│   ├── client/              client agent: networking core, P2P, outbox, local HTTP gateway
│   ├── common/              shared: UDP transport, congestion control, crypto, packet format, protocol
│   └── tests/               end-to-end, transport, gateway and feature tests
├── frontend/                web UI: index.html, app.js, style.css (no framework, no build step)
├── docs/                    diagrams, benchmark, Wireshark guide, screenshots
├── .github/workflows/       CI
└── requirements.txt         only dependency: cryptography
```

## Getting started

Requires **Python 3.10+**.

```bash
pip install -r requirements.txt
cd backend

# 1. start the server
python -m server.server --port 9000

# 2. start one client per user (each gets its own web UI port)
python -m client.main --ui-port 8080 --server 127.0.0.1:9000 --open
python -m client.main --ui-port 8081 --server 127.0.0.1:9000 --open
```

Open `http://127.0.0.1:8080`, enter the server address (or click **Tìm trong LAN**, "find on LAN"), a username and a password. New usernames are registered automatically. To run across machines, use the server's LAN IP and allow port 9000 (TCP and UDP) through the firewall.

Useful options:

| Option | Effect |
|---|---|
| `--cc bbr` | Use BBR instead of CUBIC |
| `--sim-loss 0.05 --sim-delay-ms 20` | Simulate a bad network (5 % loss, 20 ms one-way delay) |
| `--max-file-mb 512` | Server-side file size limit |
| `--no-beacon` | Disable LAN discovery |
| `python -m server.reset --dry-run` | Preview wiping accounts and history (`-y` to do it) |

Runtime data (accounts, history, keys) lives in `backend/server_data/` and `backend/client_state_<port>/` and is git-ignored.

> The user interface is in Vietnamese.

## Running the tests

```bash
cd backend
python -m unittest discover -s tests -t .
```

`tests/test_transport.py` includes throughput tests over a simulated lossy link; on a busy machine they can be slow.

## License

[MIT](LICENSE). The bundled Be Vietnam Pro font is licensed under the [SIL Open Font License](frontend/fonts/OFL-LICENSE.txt).
