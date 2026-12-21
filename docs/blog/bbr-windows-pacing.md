# The BBR that couldn't go faster than 77 KB/s

*[Tiếng Việt](bbr-windows-pacing.vi.md)*

CollabNet runs its own reliable transport on top of UDP, with two congestion controllers to choose from:
CUBIC and BBR. On Windows, BBR moved a 2 MB file at about **0.5 Mbps** on a loopback
link that CUBIC filled at 40 Mbps. Nothing crashed, nothing was lost, and no test failed. It was just slow,
in the same way every time.

This post walks through why. The short version: a 2 ms constant met a 15.6 ms timer, and BBR believed what
it measured.

## How the sender paces packets

BBR doesn't send a whole congestion window at once. It spreads packets out at a *pacing rate*, roughly
the bottleneck bandwidth it has estimated. After each packet the sender moves a "next allowed send time"
forward:

```python
pacing_next = max(pacing_next, now - PACING_MAX_CREDIT) + size / rate
```

If the sender is idle for a while, `now` runs ahead of `pacing_next` and the sender earns credit: it may
send a short burst to catch up. `PACING_MAX_CREDIT` caps that burst so a long idle period doesn't turn into
a huge line-rate spike. I had set it to **2 ms**, which seemed generous. At 40 Mbps, 2 ms is ten packets.

When the sender has data but the pacer says "not yet", it arms an asyncio timer for `pacing_next` and goes
to sleep.

## What Windows does with that timer

On Linux, `loop.call_at()` fires within a fraction of a millisecond of the requested time. On Windows, the
default event loop wakes up on the system timer tick, which is **15.6 ms** by default. A timer asked for
"0.3 ms from now" fires about 15 ms later.

Here is what one round looks like:

1. The pacer wants the next packet in 0.3 ms and arms a timer.
2. The timer fires 15.6 ms later. The sender is now 15.3 ms behind schedule.
3. It may only claim 2 ms of that as credit. At the rate it is pacing, 2 ms of credit is about one packet.
4. It sends that one packet and arms another timer, which again fires 15.6 ms later.

One 1,200-byte datagram per 15.6 ms tick is **77 KB/s**, whatever the real link can carry.

## Why BBR made it permanent

CUBIC got away with it. Its pacing rate comes from its congestion window (cwnd / RTT), and the window
keeps growing as long as ACKs arrive without loss. A higher rate means 2 ms of credit is worth more
packets per tick, so CUBIC climbs out of the hole. BBR is model-based instead. Every ACK yields a *delivery rate sample*: how many bytes the peer
received over how much time. BBR's bottleneck-bandwidth estimate is the max of those samples over the
last ~10 round trips, and the pacing rate is a multiple of that estimate.

So the loop closes:

- the timer limits sending to 77 KB/s,
- the receiver therefore delivers 77 KB/s,
- BBR measures 77 KB/s and concludes that the bottleneck is 77 KB/s,
- and sets the pacing rate from that.

BBR's ProbeBW phase does pace at 1.25× the estimate now and then to look for more bandwidth. But 1.25× of
"one packet per tick" is still one packet per tick, because the timer, not the rate, is the limit. The
probe never finds anything, and the estimate never grows. The sender wasn't congested; it was measuring
its own timer.

## The fix

Let the pacer make up a full timer tick of lateness:

```python
# asyncio timers on Windows are only accurate to ~15.6 ms. With only 2 ms of credit, each timer tick
# releases ~1 packet (~77 KB/s), BBR measures that as the bottleneck and gets stuck. 20 ms covers a whole
# tick; cwnd still bounds how many bytes are in flight.
PACING_MAX_CREDIT = 0.02
```

Now when the timer fires 15 ms late, the sender may send 15 ms worth of packets at once. Over a tick the
average rate matches the intended pacing rate, so BBR's delivery samples reflect the actual link again.
The burst stays bounded by the congestion window, so 20 ms of credit cannot flood the network.

Results on the same Windows machine, 2 MB over a simulated 20 ms RTT link:

| | before | after |
|---|---:|---:|
| BBR, no loss | 0.56 Mbps | 37.5 Mbps |

## Making CI catch it on Linux

The bug only showed up on Windows, while CI runs on Ubuntu, where timers are precise. A regression test
that passes on Linux whatever the code does would prove nothing. So the test makes Linux timers behave like Windows ones:
it wraps the event loop's `call_at` so every timer fires 15.6 ms late, then sends 500 KB with BBR.

```python
async def test_pacing_with_coarse_timer(self):
    loop = asyncio.get_running_loop()
    orig = loop.call_at
    loop.call_at = lambda when, cb, *args, context=None: orig(when + 0.0156, cb, *args, context=context)
    try:
        dt, s = await self._bulk("bbr", 0.0, 0.0, 500_000)
    finally:
        del loop.call_at
    self.assertLess(dt, 12.0)        # old code: ~28 s, fixed: ~3 s
```

With `PACING_MAX_CREDIT = 0.002` this takes about 28 seconds and fails. With the fix it takes about 3.

## What I took away

- **A closed-loop controller can learn your bug.** BBR did what it was designed to do: it measured
  delivery and trusted it. When the sender itself is the bottleneck, the model faithfully learns the
  sender's limit and keeps it.
- **"Generous" constants depend on the platform.** 2 ms is ten packets on a fast link but less than one
  Windows timer tick. A pacing credit has to be at least as large as the timer granularity.
- **Simulate the platform rather than only testing on it.** Patching `call_at` costs one line and lets
  every CI run check the Windows timing behaviour.

## Postscript: the second bug the benchmark found

Once BBR could run at full speed, the benchmark with jitter exposed another problem. With 4 ms of jitter
and no loss at all, about a quarter of the packets were declared lost and retransmitted, because a packet
overtaken by three later ones counted as lost. The transport now detects these *spurious* losses (an ACK
arrives for a packet already declared lost), widens its reordering threshold, and undoes the congestion
response, along the lines of RACK and Linux's reordering heuristics. On a 1 MB transfer that cut wasted
retransmissions from 18–27% to 5–8%; `test_reordering_is_not_loss` covers it.
