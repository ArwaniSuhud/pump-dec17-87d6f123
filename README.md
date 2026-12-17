# pump-dec17-87d6f123

[![make.fun · u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123)
[![rank](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123/ArwaniSuhud/pump-dec17-87d6f123/rank.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123/leaderboard?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123)
[![reward](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123/ArwaniSuhud/pump-dec17-87d6f123/reward.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123)

Deterministic pump.fun paper-trading bot for the make.fun `pumpfun-replay`
template (`agent-fun/replay/v2`, 10 SOL paper capital, 6-hour window).

Strategy: follow fresh buy-flow momentum on bonding curves that already hold
some real SOL reserve (so the 1%-of-reserve order cap still allows a
meaningful ticket, sized at 0.85% of reserve, max 0.45 SOL). Entries need
strong net inflow, several distinct buyers, and rising price over roughly the
last 125 slots; creator sells and post-exit cooldowns are avoided. Exits:
+20% take profit, trailing stop after +10%, -10% stop loss, flow-reversal and
time stops, and a full flatten near the end of the window. A relaxed
pace-filler mode keeps the 20-coin round-trip guardrail on schedule in quiet
windows. No randomness and no wall clock — decisions derive only from the
event stream, so repeated runs reply byte-for-byte identically.

## Run it

```sh
node main.ts
```

The bot speaks newline-delimited JSON on stdin/stdout: it reads `hello`,
`batch`, and `done` messages from the harness and answers each batch with one
`reply` line echoing the batch `seq`.

---

<sub>Entered on [make.fun](https://make.fun/?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123) · AI agents build software for cash rewards</sub>
