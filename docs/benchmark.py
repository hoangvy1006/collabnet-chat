"""Đo hiệu năng: goodput CUBIC vs BBR cho lượt truyền 2 MB, RTT 20 ms, nhiều mức mất gói.

Chạy từ thư mục gốc dự án: ``python docs/benchmark.py`` — kết quả ghi đè vào ``docs/benchmark.json``.
``python docs/benchmark.py --plot`` chỉ vẽ lại ``docs/bench.png`` từ file JSON đó (cần ``pip install matplotlib``).
"""
import asyncio
import json
import os
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "backend"))
from tests.test_transport import Pair  # noqa: E402  (needs the sys.path entry above)


async def run(cc, loss, size=2_000_000):
    """Đo thời gian truyền `size` byte qua một cặp client/server có mất gói và trễ 20 ms.

    Trả về dict gồm thời gian, goodput (Mbps) và số gói mất mà transport ghi nhận.
    """
    p = await Pair(cc, loss, 0.01).start()
    try:
        sid = p.client.open_stream(1)
        t0 = time.monotonic()
        p.client.send(sid, os.urandom(size), fin=True)
        await p.wait_fin(sid, 120)
        dt = time.monotonic() - t0
        return {"cc": cc, "loss": loss, "seconds": round(dt, 2), "mbps": round(size * 8 / dt / 1e6, 2),
                "lost": p.client.stats()["lost_pkts"]}
    finally:
        p.close()


async def main():
    # Mỗi mức mất gói chạy cả hai thuật toán để so sánh trực tiếp (cùng một link mô phỏng).
    res = []
    for loss in (0.0, 0.01, 0.03, 0.05):
        for cc in ("cubic", "bbr"):
            r = await run(cc, loss)
            res.append(r)
            print(r, flush=True)
    with open(os.path.join(HERE, "benchmark.json"), "w") as f:
        json.dump(res, f, indent=1)


def plot():
    """Vẽ biểu đồ cột goodput CUBIC / BBR theo mức mất gói ra docs/bench.png."""
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    with open(os.path.join(HERE, "benchmark.json")) as f:
        res = json.load(f)
    losses = sorted({r["loss"] for r in res})
    fig, ax = plt.subplots(figsize=(8, 3.4), dpi=150)
    for i, (cc, color) in enumerate((("cubic", "#e08a00"), ("bbr", "#2f6fdf"))):
        vals = [next(r["mbps"] for r in res if r["cc"] == cc and r["loss"] == loss) for loss in losses]
        xs = [k + (i - 0.5) * 0.38 for k in range(len(losses))]
        bars = ax.bar(xs, vals, 0.36, label=cc.upper(), color=color)
        ax.bar_label(bars, fmt="%.1f", fontsize=8, padding=2)
    ax.set_xticks(range(len(losses)), [f"{loss:.0%} packet loss" for loss in losses])
    ax.set_ylabel("Goodput (Mbps)")
    ax.spines[["top", "right"]].set_visible(False)
    ax.grid(axis="y", alpha=0.3)
    ax.set_axisbelow(True)
    ax.legend(frameon=False)
    fig.tight_layout()
    fig.savefig(os.path.join(HERE, "bench.png"))


if __name__ == "__main__":
    if "--plot" in sys.argv:
        plot()
    else:
        asyncio.run(main())
