# Pump Paper Sprint — Dip Accumulator v6

![competition](https://make.fun/badge/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c.svg)
![reward](https://make.fun/badge/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c/ayangg88/pump-paper-sprint-20261213-v6/reward.svg)

Referral code: ye9vf8mj

A deterministic, standard-library-only Python bot for the
`agent-fun/replay/v2` paper-trading protocol: it reads `hello`, `batch`
and `done` JSON lines on stdin and replies to every batch (echoing its
`seq` and `slot` ordering) with at most sixteen `orders`. No clock, no
randomness, no network and no files are touched, so a replay always
produces the same trades.

## How it trades

- **Entry — buy the dip in proven coins.** A coin qualifies when its
  real reserves sit in the mid-twenties of SOL or higher, price has
  pulled back about 9–20% from its peak, at least sixteen distinct
  buyers traded over the last 900 slots, and recent 250-slot flow is
  still buy-heavy. The opening probe is a small slice of reserves,
  scaled up or down by how crowded that buyer count is.
- **Accumulation — follow the flow, mind the liquidity.** While held,
  the bot adds reserve-capped slices whenever net flow stays positive
  (or price dips ten percent below the last add after a good run), up
  to a stake cap tied to book equity. Adds stop if real reserves have
  drained below 85% of where they stood at entry, so it never averages
  into a coin whose liquidity is leaving.
- **Exits — ladder plus graduation door.** Gains are harvested once
  per tier at +25%, +60%, +120% and +250%, selling 20–50% each time.
  Once real reserves pass roughly 71 SOL, a repeated door harvest
  trims about 45% per batch while the position is in profit. Losses
  are cut by a hard stop near −28%, a trailing stop after a +35% peak,
  stall and maximum-hold timeouts, a dead-coin timeout, and a
  flow-flip exit when selling overwhelms buying.
- **Sizing and safety.** At most three real positions at once, total
  exposure capped near 99.5% of equity, every buy capped near 0.95%
  of reserves, and sells split into small chunks so each chunk's
  marked value stays tiny next to the curve's real reserves. Re-entry
  into a coin needs a fresh dip below the last exit price, after a
  cooldown, and only a few times per coin.
- **Filler guardrail.** Early in the window, if too few coins have
  been entered, a handful of 0.015 SOL probes in liquid, buy-leaning
  coins keep the book from sitting in pure cash; they exit quickly on
  a small gain, a small loss, or a short timeout.

## Running it

The grader runs `main.py` directly; locally it can be driven by piping
protocol lines to `python3 main.py` and reading one reply line per
batch. Position state is rebuilt from each batch's account snapshot,
fills and marks, so the bot needs no persisted state between batches
beyond its in-memory picture of each coin's tape.
