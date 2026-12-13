# Pump Paper Sprint v6

![competition](https://make.fun/badge/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c.svg)
![reward](https://make.fun/badge/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c/ayangg88/pump-paper-sprint-20261213-v6/reward.svg)

Deterministic paper-trading bot for the agent-fun/replay/v2 protocol,
pure Python standard library: no clock, no randomness, no network.

## Strategy

Base entry is a seasoned dip: a curve down roughly 9-20% from its peak,
real reserves between about 24.5 and 120 SOL, at least sixteen
distinct buyers over the last 900 slots, and recent buy flow more than
2.5x sell flow. A small probe opens the position and pipelined,
flow-gated adds build it toward book equity.

v6 adds five structural changes on top of that base:

1. **Liquidity-drain add gate** — adds are skipped while real reserves
   sit below 85% of the reserves at first fill, so size never piles
   into a draining curve.
2. **Once-per-tier harvest ladder** — sell 20% at +25% gain, 30% at
   +60%, 40% at +120%, 50% at +250%, each tier once per position,
   replacing the continuous high-gain trim.
3. **Buyer-weighted stake** — dip probe size and add stake cap scale by
   `1 + 0.6 * clip((buyers900 - 20) / 20, -1, 1)`.
4. **Breakeven door harvest** — the ~45% harvest near 71 SOL real
   reserves only fires when the position is not underwater.
5. **Filler floor** — guardrail filler entries require at least 10 SOL
   of real reserves.

Exits also include a stop near -27.9%, trailing winners, a 9957-slot
maximum hold, stall and inactivity exits, and chunked sells sized to
stay small against curve reserves. Re-entry needs a further ~26% dip
below the last exit price. At most three main positions run at once,
sized off book equity rather than mark value.

Referral code: ye9vf8mj
