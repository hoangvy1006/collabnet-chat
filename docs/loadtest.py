"""Load test for the CollabNet server: many clients, every message fanned out to every other client.

The server runs in its own process (as in a real deployment); all clients share this process and one event
loop, so on a single machine the clients compete with the server for CPU and the numbers are a lower bound.

    cd backend && python ../docs/loadtest.py                  # 10, 25, 50 clients
    cd backend && python ../docs/loadtest.py --clients 20 --rate 2 --seconds 15

Each client sends `rate` public messages per second for `seconds` seconds. A public message is delivered to
every other client, so the server has to push clients × (clients - 1) × rate messages per second. Latency is
measured from `send_message()` to the `msg` event at the receiver (same clock, same process). Every client
also sends one direct message per second to a random peer, which is end-to-end encrypted.
"""
import argparse
import asyncio
import json
import os
import random
import shutil
import socket
import subprocess
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
BACKEND = os.path.join(os.path.dirname(HERE), "backend")
sys.path.insert(0, BACKEND)
from client.core import ClientCore  # noqa: E402


def free_udp_port():
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def pct(xs, p):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(len(xs) * p))] if xs else float("nan")


async def run_round(n, rate, seconds, port, tmp):
    loop = asyncio.get_running_loop()
    clients, sent, tasks = [], {}, []
    lat_pub, lat_dm, got = [], [], [0]

    async def consume(core):
        q = core.subscribe()
        while True:
            typ, d = await q.get()
            if typ == "msg" and d.get("from") != core.user:
                t0 = sent.get(d.get("text"))
                if t0 is not None:
                    (lat_dm if d.get("to") == core.user else lat_pub).append(time.perf_counter() - t0)
                    got[0] += 1

    t_login = time.perf_counter()
    for i in range(n):
        core = ClientCore(loop, os.path.join(tmp, f"u{i}"))
        clients.append(core)
        tasks.append(loop.create_task(consume(core)))
    await asyncio.gather(*(c.login("127.0.0.1", port, f"user{i:03d}", "load-test") for i, c in enumerate(clients)))
    login_s = time.perf_counter() - t_login
    # chờ mọi client biết khoá E2E của nhau để tin riêng được mã hoá
    for _ in range(100):
        if all(len(c.peer_keys) >= n for c in clients):
            break
        await asyncio.sleep(0.1)

    expected = [0]

    async def sender(i, c):
        peers = [x.user for x in clients if x is not c]
        k = 0
        start = time.perf_counter()
        while time.perf_counter() - start < seconds:
            text = f"load {i} {k}"
            sent[text] = time.perf_counter()
            c.send_message("*", text)
            expected[0] += n - 1
            if k % rate == 0:
                dm = f"dm {i} {k}"
                sent[dm] = time.perf_counter()
                c.send_message(random.choice(peers), dm)
                expected[0] += 1
            k += 1
            await asyncio.sleep(max(0.0, start + k / rate - time.perf_counter()))

    t0 = time.perf_counter()
    await asyncio.gather(*(sender(i, c) for i, c in enumerate(clients)))
    deadline = time.perf_counter() + 30
    while got[0] < expected[0] and time.perf_counter() < deadline:
        await asyncio.sleep(0.1)
    elapsed = time.perf_counter() - t0
    for c in clients:
        await c.logout()
    for t in tasks:
        t.cancel()
    ms = lambda x: round(x * 1000, 1)  # noqa: E731
    return {
        "clients": n, "rate_per_client": rate, "seconds": seconds, "login_s": round(login_s, 2),
        "deliveries_expected": expected[0], "deliveries": got[0],
        "delivered_per_s": round(got[0] / elapsed),
        "public_p50_ms": ms(pct(lat_pub, .5)), "public_p95_ms": ms(pct(lat_pub, .95)), "public_p99_ms": ms(pct(lat_pub, .99)),
        "dm_p50_ms": ms(pct(lat_dm, .5)), "dm_p95_ms": ms(pct(lat_dm, .95)),
    }


async def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--clients", type=int, nargs="*", default=[10, 25, 50])
    ap.add_argument("--rate", type=int, default=2, help="public messages per client per second")
    ap.add_argument("--seconds", type=int, default=10)
    ap.add_argument("--json", default=os.path.join(HERE, "loadtest.json"))
    args = ap.parse_args()

    results = []
    for n in args.clients:
        tmp = tempfile.mkdtemp(prefix="collabnet-load-")
        port = free_udp_port()
        srv = subprocess.Popen([sys.executable, "-m", "server.server", "--host", "127.0.0.1", "--port", str(port),
                                "--data-dir", os.path.join(tmp, "server"), "--no-beacon"], cwd=BACKEND,
                               stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            await asyncio.sleep(1.5)
            r = await run_round(n, args.rate, args.seconds, port, tmp)
            results.append(r)
            print(json.dumps(r), flush=True)
        finally:
            srv.terminate()
            srv.wait(10)
            shutil.rmtree(tmp, ignore_errors=True)
    meta = {"python": sys.version.split()[0], "platform": sys.platform, "results": results}
    with open(args.json, "w", encoding="utf-8") as f:
        json.dump(meta, f, indent=2)


if __name__ == "__main__":
    asyncio.run(main())
