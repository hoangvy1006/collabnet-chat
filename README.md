# CollabNet

[![tests](https://github.com/hoangvy1006/collabnet-chat/actions/workflows/tests.yml/badge.svg)](https://github.com/hoangvy1006/collabnet-chat/actions/workflows/tests.yml)
[![release](https://img.shields.io/github/v/release/hoangvy1006/collabnet-chat)](https://github.com/hoangvy1006/collabnet-chat/releases/latest)
![Python](https://img.shields.io/badge/python-3.10%2B-blue)
![License: MIT](https://img.shields.io/badge/license-MIT-green)

**English** · [Tiếng Việt](README.vi.md)

A LAN messenger with end-to-end encrypted direct messages and peer-to-peer file transfer, built on a **reliable transport protocol I wrote from scratch on top of UDP**: QUIC-style independent streams, ACK/SACK, loss recovery and CUBIC / BBR congestion control. No internet, no third-party servers, no frameworks: plain Python `asyncio` on the back end and vanilla JavaScript in the browser.

![CollabNet: public chat, an end-to-end encrypted direct message, its safety code, and the Vietnamese UI](docs/demo.gif)

Try it with one command, which starts a server and three signed-in users (alice, bob, carol) and opens a browser tab for each:

```bash
pip install -r requirements.txt
python demo.py            # add --lang vi for the Vietnamese UI
```

## Highlights

- **Custom transport over UDP.** Every chat message travels on its own stream, so a lost packet or a 500 MB file in flight never blocks other messages (no head-of-line blocking). Includes packet framing, selective ACKs, retransmission, flow control, keep-alives and two congestion controllers (CUBIC and BBR). Loss detection adapts to reordering: when an ACK shows a "lost" packet was only late, the transport widens its thresholds and undoes the congestion response (in the spirit of RACK).
- **End-to-end encrypted direct messages.** Each user has a static X25519 key; a DM is sealed with AES-256-GCM under a key derived from both users' keys, so the server relays and stores only ciphertext. Peer keys are pinned on first use, a key change triggers a warning, and both people can compare a 30-digit safety code. [Details and limits below](#security-model).
- **Encrypted transport.** X25519 key exchange → HKDF → AES-256-GCM on every datagram, with an Ed25519 server identity that clients pin on first use (TOFU) to detect man-in-the-middle attacks. Passwords are stored as salted PBKDF2 hashes.
- **Peer-to-peer files.** File bytes go directly between clients over the same encrypted transport; the server only introduces peers and never sees file contents. SHA-256 is verified on arrival, and files for offline users wait in the sender's outbox.
- **Messenger features** (inspired by Zalo, a popular Vietnamese chat app): replies with quotes, emoji reactions, unsend within 24 h, pinned messages, forwarding, typing indicators, delivered / seen receipts, "last seen" status, user-created groups with owner permissions, accent-insensitive message search, `@mentions`, and an image viewer.
- **Zero-dependency web UI.** A small HTTP/1.1 server written directly on `asyncio` serves the UI, a JSON API and Server-Sent Events. English and Vietnamese, light and dark themes, works on mobile.
- **Durable history.** The server keeps chat history in SQLite (WAL mode) and replays to each user only what they are allowed to see; older JSON history is migrated on first start.
- **Tested.** 67 automated tests (end-to-end scenarios over a simulated lossy link, transport, crypto, storage) plus ruff, mypy and coverage (about 82 % of lines), run in CI on every push.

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
| 0 % | 39.5 Mbps | 36.6 Mbps |
| 1 % | 4.6 Mbps | 18.5 Mbps |
| 3 % | 2.2 Mbps | 18.8 Mbps |
| 5 % | 1.3 Mbps | 17.7 Mbps |

Numbers come from loopback on one Windows laptop, so treat them as relative, not absolute. Re-run with `python docs/benchmark.py` and redraw the chart with `python docs/benchmark.py --plot`.

> **A bug worth mentioning.** BBR used to stall at ~0.5 Mbps on Windows. asyncio timers there fire up to ~15 ms late, but the pacer only credited 2 ms of lateness, so each timer tick released about one packet. BBR then measured that artificially low delivery rate as the bottleneck bandwidth and locked itself in. Pacing now credits up to one timer tick (`PACING_MAX_CREDIT`), and `test_pacing_with_coarse_timer` reproduces Windows-style timers on any OS so CI catches a regression. The full story: [The BBR that couldn't go faster than 77 KB/s](docs/blog/bbr-windows-pacing.md).

### Server load

`docs/loadtest.py` starts a server process and N clients that each post 2 public messages per second for 10 s. Every public message is fanned out to all other clients, and each client also sends one end-to-end encrypted DM per second. Latency is measured from send to receive:

| Clients | Deliveries / s | Delivered | Public p50 / p95 | DM p50 / p95 | All logged in |
|---:|---:|---:|---:|---:|---:|
| 10 | 190 | 1,900 / 1,900 | 15 / 26 ms | 19 / 27 ms | 0.5 s |
| 25 | 1,223 | 12,250 / 12,250 | 58 / 101 ms | 63 / 103 ms | 2.7 s |
| 50 | 4,943 | 49,500 / 49,500 | 216 / 416 ms | 238 / 579 ms | 9.8 s |

All clients run in one Python process on the same laptop as the server, so at 50 clients they compete with it for CPU; treat the numbers as a lower bound. Logins are slower at scale because each new account's password is hashed with PBKDF2 on the server.

## Security model

| | Protected from the network | Protected from the server |
|---|---|---|
| Direct messages (text, replies) | ✅ transport encryption | ✅ end-to-end encrypted |
| Public and group chat | ✅ transport encryption | ❌ the server reads them to deliver to everyone |
| Files | ✅ encrypted peer-to-peer | ✅ contents never touch the server (file names and sizes do) |
| Metadata (who talks to whom, when) | ✅ | ❌ |

How DM encryption works ([backend/common/e2e.py](backend/common/e2e.py)): each user has a long-term X25519 key stored only on their device. The sender derives a key with X25519 + HKDF from the two users' keys and seals the text with AES-256-GCM; the message id, sender and recipient are bound in as associated data, so the server cannot swap a ciphertext into another conversation. The server distributes public keys, and clients pin them on first use and warn when one changes. The safety code lets two people confirm in person that nobody substituted a key.

Known limits, stated plainly: the key pair is static, so there is **no forward secrecy between messages** (unlike the Signal double ratchet); a user's history is readable only on the device that holds their key; and trust-on-first-use means the very first key exchange relies on the server unless the safety code is checked.

## Project structure

```
collabnet-chat/
├── backend/                 Python code; run every command from here
│   ├── server/              central server: auth, presence, routing, history, groups, reactions…
│   ├── client/              client agent: networking core, P2P, outbox, local HTTP gateway
│   ├── common/              shared: UDP transport, congestion control, crypto, packet format, protocol
│   └── tests/               end-to-end, transport, gateway and feature tests
├── frontend/                web UI: index.html, app.js, style.css (no framework, no build step)
├── docs/                    diagrams, benchmark, load test, blog post, Wireshark guide, screenshots
├── demo.py                  one-command demo: server + three signed-in clients
├── packaging/               PyInstaller build, smoke test, QUICKSTART for release zips
├── site/                    project page (GitHub Pages)
├── Dockerfile               server image; docker-compose.yml next to it
├── .github/workflows/       CI: ruff, mypy, tests with coverage on Python 3.10 and 3.12
├── pyproject.toml           ruff / mypy / coverage settings
└── requirements.txt         only runtime dependency: cryptography
```

## Download and deploy

Project page: **https://hoangvy1006.github.io/collabnet-chat/**

| Way | What you get |
|---|---|
| [Latest release](https://github.com/hoangvy1006/collabnet-chat/releases/latest) | `collabnet-server` and `collabnet-client` as single executables for Windows, Linux and macOS. No Python needed; double-click the client and a browser tab opens. |
| Docker | The server as a container image, `ghcr.io/hoangvy1006/collabnet-server` (amd64 and arm64). |
| Source | `python demo.py` for a local demo, or the steps under [Getting started](#getting-started). |

Typical LAN setup: run the server on one always-on machine and give everyone the client.

```bash
# server, with Docker (data survives restarts in the collabnet-data volume)
docker run -d --name collabnet --restart unless-stopped \
  -p 9000:9000/tcp -p 9000:9000/udp -v collabnet-data:/data \
  ghcr.io/hoangvy1006/collabnet-server
# or: docker compose up -d   (see docker-compose.yml; use network_mode: host on Linux for "Find on LAN")
```

Open port 9000 for both TCP and UDP on the server's firewall. Clients then connect to `<server LAN IP>:9000`. The executables are not code-signed, so Windows SmartScreen and macOS Gatekeeper warn on first launch; `QUICKSTART.txt` in each zip explains how to allow them.

Releases are built by [.github/workflows/release.yml](.github/workflows/release.yml) whenever a `v*` tag is pushed: it builds the executables on all three systems, runs [packaging/smoke_test.py](packaging/smoke_test.py) against each (server, two clients, an end-to-end encrypted message), pushes the Docker image and publishes the release. To build the executables yourself: `pip install pyinstaller && python packaging/build.py`.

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

Open `http://127.0.0.1:8080`, enter the server address (or click **Find on LAN**), a username and a password. New usernames are registered automatically. To run across machines, use the server's LAN IP and allow port 9000 (TCP and UDP) through the firewall.

Useful options:

| Option | Effect |
|---|---|
| `--cc bbr` | Use BBR instead of CUBIC |
| `--sim-loss 0.05 --sim-delay-ms 20` | Simulate a bad network (5 % loss, 20 ms one-way delay) |
| `--max-file-mb 512` | Server-side file size limit |
| `--no-beacon` | Disable LAN discovery |
| `python -m server.reset --dry-run` | Preview wiping accounts and history (`-y` to do it) |

Runtime data (accounts, the SQLite history, keys) lives in `backend/server_data/` and `backend/client_state_<port>/` and is git-ignored.

The UI language button (EN / VI) in the sidebar switches between English and Vietnamese. Code comments are in Vietnamese.

## Running the tests

```bash
cd backend
python -m unittest discover -s tests -t .
```

`tests/test_transport.py` includes throughput tests over a simulated lossy link; on a busy machine they can be slow.

Lint, type-check and coverage, as CI runs them:

```bash
pip install -r requirements-dev.txt
ruff check .
mypy                                   # type-checks backend/common (transport, crypto, congestion control)
cd backend && coverage run --rcfile=../pyproject.toml -m unittest discover -s tests -t . && coverage report --rcfile=../pyproject.toml
```

## License

[MIT](LICENSE). The bundled Be Vietnam Pro font is licensed under the [SIL Open Font License](frontend/fonts/OFL-LICENSE.txt).
