#!/usr/bin/env python3
"""Deterministic paper-trading bot speaking agent-fun/replay/v2.

Pure standard library, no clock, no randomness, no network, no files.
Input is JSON lines (hello, then batches, then done) on stdin; output is
one compact reply line per batch on stdout.

v6 idea — structural refinement of the deeper-dip breadth strategy.
Entries still wait for a seasoned curve to fall roughly 9-20% below its
peak while real reserves sit between about 24.5 and 120 SOL and at
least sixteen distinct buyers have shown up over the last 900 slots,
with recent buy flow more than 2.5x sell flow. Five structural changes
sit on top of that base:

1. Liquidity-drain add gate: pipelined flow adds are skipped while the
   coin's real reserves have fallen below 85% of the reserves seen at
   the first fill, so size never accumulates into a draining curve.
2. Once-per-tier harvest ladder: instead of trimming continuously at
   high gain, sell 20% at +25%, 30% at +60%, 40% at +120% and 50% at
   +250%, each tier at most once per position.
3. Buyer-weighted stake: dip entries scale probe size and the add
   stake cap by 1 + 0.6 * clip((buyers900 - 20) / 20, -1, 1), so
   broadly-bought dips get up to 1.6x and thin ones as little as 0.4x.
4. Door harvest (about 45% near 71 SOL real reserves) only fires when
   the position is at least breakeven.
5. Filler guardrail entries require at least 10 SOL of real reserves.

Stops near -27.9%, trailing winners, a long 9957-slot maximum hold,
re-entry only after a further ~26% dip below the last exit price, and
chunked sells that stay small against curve reserves all carry over.
Per-slot order flow is kept on a rolling tape for each mint observed.
"""

import json
import math
import sys
from collections import deque

LAMPORTS = 1e9  # lamports in one SOL, kept as float for price arithmetic

# Merged parameters: tuned base overrides plus the five v6 structural
# knobs (addRealGate, ladder tiers, stakeScoreW, doorMinGain,
# fillerRealLo). harvestGain/harvestFrac remain for reference; the
# ladder below replaces that continuous harvest.
PARAMS = {
    "maxPos": 3,
    "probeFrac": 0.0095,
    "stakeFrac": 1.0367337598270325,
    "exposureFrac": 0.995,
    "addEvery": 0,
    "addFrac": 0.0095,
    "addFlow": 1,
    "addGainMin": -0.4488071721047163,
    "addDip": 0.1,
    "earnMark": 0.239888034760952,
    "stop": -0.27925610542297363,
    "trailArm": 0.3454284131526947,
    "trail": 0.2809146359562874,
    "harvestGain": 1.2570310132837565,
    "harvestFrac": 0.17358904894010055,
    "harvestEvery": 0,
    "maxHold": 9957,
    "stall": 2432,
    "cooldown": 300,
    "maxEntries": 3,
    "flowExit": 1,
    "flowExitFrac": 0.02855947971343994,
    "youngReal": 10,
    "youngRealHi": 78,
    "maxAgeYoung": 2500,
    "velMin": 999,
    "buyersMin": 8,
    "buyRatio": 1.5,
    "gradReal": 82.43538091455571,
    "gradVel": 2.7757673557330462,
    "dipBuyers": 16,
    "dipLo": 0.09070963144302369,
    "dipHi": 0.20021125280332655,
    "dipReal": 24.53896400928497,
    "dipRealHi": 120,
    "sellChunkFrac": 0.007264257550239564,
    "sellChunks": 16,
    "buySlip": 1000,
    "sellSlip": 10000,
    "minReal": 5,
    "doorReal": 71.11230337619781,
    "doorFrac": 0.45456358988836276,
    "reentryDip": 0.2598545761500651,
    "pipeAdds": 1,
    "buyCap": 0.0095,
    "fixZero": 0,
    "addCapFrac": 0.0095,
    "entryScoreGrad": 0.15356108484693412,
    "lateCutoff": 0,
    "doorMinGain": 0,
    "dipFlowRatio": 2.5,
    "dipVelMin": -999,
    "dipScoreW": 0.1,
    "addMaxGain": 0.5,
    "stakeBoost": 0,
    "gradScoreW": 1,
    "addRealGate": 0.85,
    "stakeScoreW": 0.6,
    "fillerRealLo": 10,
}

# Once-per-tier harvest ladder: (gain threshold, fraction sold).
LADDER = ((0.25, 0.2), (0.6, 0.3), (1.2, 0.4), (2.5, 0.5))


def as_float(value):
    """Convert a u64 wire value (decimal string or int) to float."""
    if isinstance(value, str):
        return float(int(value))
    return float(value)


class CoinState:
    """Everything remembered about one mint's curve and tape."""

    __slots__ = (
        "first", "last", "price", "mark", "real", "mark_real", "peak",
        "tape", "complete", "entries", "cool", "last_exit_price",
    )

    def __init__(self, slot):
        self.first = slot
        self.last = slot
        self.price = 0.0
        self.mark = 0.0
        self.real = 0.0
        self.mark_real = 0.0
        self.peak = 0.0
        self.tape = deque()  # rows of [slot, buy_sol, sell_sol, buyer set]
        self.complete = False
        self.entries = 0
        self.cool = 0
        self.last_exit_price = 0.0


class PositionState:
    """Bookkeeping for one open position beyond the account snapshot."""

    __slots__ = (
        "entry_slot", "peak", "last_add_price", "last_add_slot",
        "last_harvest_slot", "filler", "harvests", "channel",
        "score_mult", "ladder_tier", "entry_real",
    )

    def __init__(self, slot, peak, last_add_price, filler,
                 channel="dip", score_mult=1.0, entry_real=0.0):
        self.entry_slot = slot
        self.peak = peak
        self.last_add_price = last_add_price
        self.last_add_slot = slot
        self.last_harvest_slot = -9999
        self.filler = filler
        self.harvests = 0
        self.channel = channel
        self.score_mult = score_mult
        self.ladder_tier = 0
        self.entry_real = entry_real


class Bot:
    def __init__(self):
        self.coins = {}
        self.poss = {}
        self.entered = set()
        self.filler = set()
        self.pend_chan = {}  # mint -> (channel, stake score multiplier)
        self.first_slot = -1
        # Latest account snapshot, refreshed before every decision.
        self.cash = 0  # lamports, integer
        self.positions = {}  # mint -> (token_amount, cost_lamports)
        self.pending = {}  # client_id -> order dict awaiting its fill
        self.next_id = 1

    def coin(self, mint, slot):
        found = self.coins.get(mint)
        if found is None:
            found = CoinState(slot)
            self.coins[mint] = found
        return found

    @staticmethod
    def window_stats(coin, slot, span):
        """Buy SOL, sell SOL and distinct buyers inside a slot window."""
        buy_total = 0.0
        sell_total = 0.0
        buyers = set()
        for row in reversed(coin.tape):
            if row[0] < slot - span:
                break
            buy_total += row[1]
            sell_total += row[2]
            buyers.update(row[3])
        return buy_total, sell_total, len(buyers)

    def open_position(self, mint, slot, coin):
        """Create tracked state for a newly held mint."""
        peak = (coin.mark or coin.price) if coin is not None else 0.0
        last_add = coin.price if coin is not None else 0.0
        channel, score_mult = self.pend_chan.get(mint, ("dip", 1.0))
        entry_real = coin.real if coin is not None else 0.0
        self.poss[mint] = PositionState(
            slot, peak, last_add, mint in self.filler,
            channel=channel, score_mult=score_mult,
            entry_real=entry_real)

    def on_batch(self, batch):
        p = PARAMS
        slot = batch["slot"]
        if self.first_slot < 0:
            self.first_slot = slot

        # Events first: refresh curve state, aggregate this slot's flow.
        touched = {}  # mint -> [buy_sol, sell_sol, set of buyers]
        for ev in batch.get("events") or []:
            mint = ev["mint"]
            coin = self.coin(mint, slot)
            kind = ev.get("event")
            if kind == "CreateEvent":
                vt = as_float(ev["virtual_token_reserves"])
                vs = as_float(ev["virtual_quote_reserves"])
                if vt > 0:
                    coin.price = vs / vt
                    if coin.price > coin.peak:
                        coin.peak = coin.price
            elif kind == "CompleteEvent":
                coin.complete = True
            elif kind == "TradeEvent":
                vt = as_float(ev["virtual_token_reserves"])
                vs = as_float(ev["virtual_quote_reserves"])
                if vt > 0:
                    coin.price = vs / vt
                    coin.real = as_float(ev["real_sol_reserves"]) / LAMPORTS
                    coin.last = slot
                    if coin.price > coin.peak:
                        coin.peak = coin.price
                agg = touched.get(mint)
                if agg is None:
                    agg = [0.0, 0.0, set()]
                    touched[mint] = agg
                amount = as_float(ev["sol_amount"]) / LAMPORTS
                if ev.get("is_buy"):
                    agg[0] += amount
                    user = ev.get("user")
                    if user:
                        agg[2].add(user)
                else:
                    agg[1] += amount

        # Append one aggregated tape row per touched mint, prune old rows.
        for mint, agg in touched.items():
            coin = self.coins[mint]
            coin.tape.append([slot, agg[0], agg[1], agg[2]])
            while coin.tape and coin.tape[0][0] < slot - 1200:
                coin.tape.popleft()

        # Marks give an external price view for mints already known.
        for mark in batch.get("marks") or []:
            coin = self.coins.get(mark["mint"])
            if coin is None:
                continue
            vt = as_float(mark["virtual_token_reserves"])
            vq = as_float(mark["virtual_quote_reserves"])
            if vt > 0 and vq > 0:
                coin.mark = vq / vt
                coin.mark_real = as_float(mark["real_quote_reserves"]) / LAMPORTS

        # Fills update entry counts, add markers and exit cooldowns.
        for fill in batch.get("fills") or []:
            if fill.get("status") != "filled":
                continue
            mint = fill["mint"]
            if fill.get("side") == "buy":
                self.entered.add(mint)
                coin = self.coins.get(mint)
                if mint not in self.poss:
                    self.open_position(mint, slot, coin)
                    if coin is not None:
                        coin.entries += 1
                elif coin is not None:
                    held = self.poss[mint]
                    held.last_add_price = coin.price
                    held.last_add_slot = slot
            elif mint not in self.positions:
                self.poss.pop(mint, None)
                coin = self.coins.get(mint)
                if coin is not None:
                    coin.cool = slot + p["cooldown"]
                    coin.last_exit_price = coin.price

        # Reconcile tracked positions with the reported account.
        for mint in list(self.poss.keys()):
            if mint not in self.positions:
                del self.poss[mint]
        for mint in self.positions.keys():
            if mint not in self.poss:
                self.open_position(mint, slot, self.coins.get(mint))
                self.entered.add(mint)

        pend_sell = set()
        pend_buy = set()
        for order in self.pending.values():
            if order["side"] == "sell":
                pend_sell.add(order["mint"])
            else:
                pend_buy.add(order["mint"])

        exposure = 0.0
        cash = float(self.cash) / LAMPORTS
        for _mint, (_tokens, cost) in self.positions.items():
            exposure += float(cost) / LAMPORTS
        pending_spend = 0.0
        pend_amt = {}
        for order in self.pending.values():
            if order["side"] == "buy":
                amt = as_float(order["quote_lamports"]) / LAMPORTS
                pending_spend += amt
                pend_amt[order["mint"]] = pend_amt.get(order["mint"], 0.0) + amt
        # Size off book equity only; marks carry our own price impact.
        equity = cash + exposure
        spent_this_batch = 0.0
        orders = []

        def buy(mint, sol):
            nonlocal spent_this_batch
            coin = self.coins[mint]
            size = min(
                sol,
                p["buyCap"] * max(coin.real, coin.mark_real),
                (cash - 0.1 - pending_spend - spent_this_batch) * 0.99,
            )
            if size < 0.01 or len(orders) >= 16:
                return 0.0
            orders.append({
                "side": "buy",
                "mint": mint,
                "quote_lamports": str(math.floor(size * LAMPORTS)),
                "max_slippage_bps": p["buySlip"],
            })
            spent_this_batch += size
            return size

        def sell_chunked(mint, frac):
            holding = self.positions.get(mint)
            coin = self.coins[mint]
            if holding is None:
                return False
            total = math.floor(float(holding[0]) * min(frac, 1))
            if total <= 0:
                return False
            ref_price = coin.mark or coin.price
            real_ref = max(coin.mark_real, coin.real, 1)
            # Each chunk's mark value stays tiny versus real reserves.
            chunk = total
            if ref_price > 0:
                max_val = p["sellChunkFrac"] * real_ref
                max_tok = math.floor(max_val * LAMPORTS / ref_price)
                if 0 < max_tok < chunk:
                    chunk = max_tok
                if p["fixZero"] and chunk <= 0:
                    chunk = total
            left = total
            placed = False
            count = 0
            while left > 0 and len(orders) < 16 and count < p["sellChunks"]:
                take = left if left < chunk else chunk
                if take <= 0:
                    break
                orders.append({
                    "side": "sell",
                    "mint": mint,
                    "token_amount": str(take),
                    "max_slippage_bps": p["sellSlip"],
                })
                left -= take
                placed = True
                count += 1
            return placed

        # Exits, in priority order: filler, door harvest (breakeven or
        # better only), stop, trail, age, stall, then the ladder.
        selling = set()
        for mint in sorted(self.positions.keys()):
            if mint in pend_sell:
                continue
            holding = self.positions[mint]
            coin = self.coins.get(mint)
            pos = self.poss.get(mint)
            if coin is None or pos is None:
                continue
            price = coin.price or coin.mark
            if price <= 0:
                continue
            if price > pos.peak:
                pos.peak = price
            entry = float(holding[1]) / float(holding[0])
            if entry <= 0:
                continue
            gain = price / entry - 1
            peak_gain = pos.peak / entry - 1
            held_slots = slot - pos.entry_slot
            frac = 0.0
            if pos.filler and (held_slots > 300 or gain >= 0.05 or gain <= -0.05):
                frac = 1
            elif coin.complete:
                frac = 0.0
            elif (
                coin.real >= p["doorReal"]
                and gain >= p["doorMinGain"]
                and slot - pos.last_harvest_slot >= p["harvestEvery"]
            ):
                frac = p["doorFrac"]
                pos.last_harvest_slot = slot
            elif gain <= p["stop"]:
                frac = 1
            elif peak_gain >= p["trailArm"] and price <= pos.peak * (1 - p["trail"]):
                frac = 1
            elif held_slots > p["maxHold"]:
                frac = 1
            elif held_slots > p["stall"] and peak_gain < 0.25:
                frac = 1
            elif slot - coin.last > 900 and held_slots > 300:
                frac = 1
            else:
                # Once-per-tier ladder: jump straight to the highest
                # tier the current gain has reached, sell that tier's
                # fraction, and never revisit a tier already taken.
                tier = 0
                for threshold, _tier_frac in LADDER:
                    if gain >= threshold:
                        tier += 1
                if tier > pos.ladder_tier and slot - pos.last_harvest_slot >= p["harvestEvery"]:
                    frac = LADDER[tier - 1][1]
                    pos.ladder_tier = tier
                    pos.last_harvest_slot = slot
                    pos.harvests += 1
            if not frac and p["flowExit"] and held_slots > 100 and gain < 0.3:
                flow_buy, flow_sell, _buyers = self.window_stats(coin, slot, 250)
                if flow_sell > 2 * max(flow_buy, 0.01) and flow_sell > p["flowExitFrac"] * max(coin.real, 1):
                    frac = 1
            if frac > 0 and sell_chunked(mint, frac):
                selling.add(mint)

        # Adds: accumulate while net flow stays positive, but never
        # into a curve whose real reserves drained below the gate.
        for mint in sorted(self.positions.keys()):
            if len(orders) >= 16:
                break
            if mint in selling or mint in pend_sell or (not p["pipeAdds"] and mint in pend_buy):
                continue
            holding = self.positions[mint]
            coin = self.coins.get(mint)
            pos = self.poss.get(mint)
            if coin is None or pos is None or pos.filler or coin.complete or coin.price <= 0:
                continue
            if p["addRealGate"] and pos.entry_real > 0 and coin.real < pos.entry_real * p["addRealGate"]:
                continue
            if slot - pos.last_add_slot < p["addEvery"]:
                continue
            cost = float(holding[1]) / LAMPORTS + (pend_amt.get(mint, 0.0) if p["pipeAdds"] else 0.0)
            stake_cap = (
                p["stakeFrac"]
                * pos.score_mult
                * (1 + p["stakeBoost"] * max(0.0, math.log10(max(equity, 1) / 10)))
                * equity
            )
            if cost >= stake_cap or exposure >= p["exposureFrac"] * equity:
                continue
            entry = float(holding[1]) / float(holding[0])
            price = coin.price or coin.mark
            gain = price / entry - 1 if entry > 0 else 0.0
            peak_gain = pos.peak / entry - 1 if entry > 0 else 0.0
            flow_buy, flow_sell, _buyers = self.window_stats(coin, slot, 250)
            flow = flow_buy - flow_sell
            dip_add = (
                p["addDip"] > 0
                and peak_gain >= p["earnMark"]
                and pos.last_add_price > 0
                and coin.price <= pos.last_add_price * (1 - p["addDip"])
                and gain > -0.35
            )
            if gain > p["addMaxGain"]:
                continue
            if not dip_add:
                if gain < p["addGainMin"]:
                    continue
                if flow < p["addFlow"]:
                    continue
            want = min(
                p["addCapFrac"] * max(coin.real, coin.mark_real),
                stake_cap - cost,
                p["exposureFrac"] * equity - exposure,
            )
            placed = buy(mint, want)
            if placed > 0:
                exposure += placed

        # Entries: young, graduation and seasoned-dip lanes, best first.
        held_n = len(self.positions) + sum(1 for m in pend_buy if m not in self.positions)
        if (
            held_n < p["maxPos"]
            and exposure < p["exposureFrac"] * equity
            and (not p["lateCutoff"] or slot - self.first_slot < p["lateCutoff"])
        ):
            candidates = []
            for mint in touched.keys():
                coin = self.coins[mint]
                if coin.complete or mint in self.positions or mint in pend_buy:
                    continue
                if coin.entries >= p["maxEntries"] or slot < coin.cool or coin.price <= 0:
                    continue
                if coin.real < p["minReal"] or coin.real > 80:
                    continue
                if (
                    p["reentryDip"] > 0
                    and coin.entries > 0
                    and coin.last_exit_price > 0
                    and coin.price > coin.last_exit_price * (1 - p["reentryDip"])
                ):
                    continue
                age = slot - coin.first
                buy250, sell250, buyers250 = self.window_stats(coin, slot, 250)
                velocity = buy250 - sell250
                drawdown = coin.price / coin.peak - 1 if coin.peak > 0 else 0.0
                qualifies = False
                score = 0.0
                channel = "dip"
                score_mult = 1.0
                if (
                    age <= p["maxAgeYoung"]
                    and p["youngReal"] <= coin.real <= p["youngRealHi"]
                    and velocity >= p["velMin"]
                    and buyers250 >= p["buyersMin"]
                    and buy250 > p["buyRatio"] * max(sell250, 0.01)
                ):
                    qualifies = True
                    channel = "young"
                    score = velocity + buyers250 * 0.2
                if (
                    coin.real >= p["gradReal"]
                    and velocity >= p["gradVel"]
                    and buyers250 >= 6
                    and buy250 > 1.5 * max(sell250, 0.01)
                ):
                    grad_score = velocity * p["gradScoreW"] + p["entryScoreGrad"]
                    if not qualifies or grad_score > score:
                        channel = "grad"
                    qualifies = True
                    score = max(score, grad_score)
                if p["dipReal"] <= coin.real <= p["dipRealHi"] and -p["dipHi"] <= drawdown <= -p["dipLo"]:
                    _b900, _s900, buyers900 = self.window_stats(coin, slot, 900)
                    if (
                        buyers900 >= p["dipBuyers"]
                        and buy250 > p["dipFlowRatio"] * sell250
                        and velocity >= p["dipVelMin"]
                    ):
                        dip_score = 3 + buyers900 * p["dipScoreW"]
                        if not qualifies or dip_score >= score:
                            channel = "dip"
                        qualifies = True
                        score = max(score, dip_score)
                        # Buyer breadth weights the stake: twenty
                        # distinct buyers is neutral, forty doubles
                        # the weight term, zero floors it.
                        norm = min(1.0, max(-1.0, (buyers900 - 20) / 20))
                        score_mult = max(0.25, 1 + p["stakeScoreW"] * norm)
                if qualifies:
                    candidates.append((-score, mint, channel, score_mult))
            candidates.sort(key=lambda item: (item[0], item[1]))
            for _neg_score, mint, channel, score_mult in candidates:
                if held_n >= p["maxPos"] or len(orders) >= 16:
                    break
                coin = self.coins[mint]
                placed = buy(mint, p["probeFrac"] * max(coin.real, 1) * score_mult)
                if placed > 0:
                    held_n += 1
                    exposure += placed
                    self.pend_chan[mint] = (channel, score_mult)

        # Filler guardrail keeps breadth up if real entries run dry.
        elapsed = slot - self.first_slot
        if len(self.entered) < 22 and elapsed > 2500 and len(self.entered) < min(22, elapsed / 2200):
            held2 = len(self.positions) + sum(1 for m in pend_buy if m not in self.positions)
            for mint in sorted(touched.keys()):
                if held2 >= 4 or len(orders) >= 16:
                    break
                coin = self.coins[mint]
                if coin.complete or mint in self.positions or mint in self.entered or coin.entries:
                    continue
                if coin.real < p["fillerRealLo"] or coin.real > 72 or coin.price <= 0:
                    continue
                flow_buy, flow_sell, buyers = self.window_stats(coin, slot, 450)
                if buyers < 3 or flow_buy < 1.2 * max(flow_sell, 0.01):
                    continue
                self.filler.add(mint)
                if buy(mint, 0.015) > 0:
                    held2 += 1

        # Forget stale mints we do not hold once the map grows large.
        if len(self.coins) >= 4000:
            for mint, coin in list(self.coins.items()):
                if mint not in self.positions and slot - coin.last > 12000:
                    del self.coins[mint]

        return orders[:16]

    def apply_account(self, account):
        self.cash = int(account["cash_lamports"])
        positions = {}
        for entry in account.get("positions") or []:
            tokens = int(entry["token_amount"])
            if tokens > 0:
                positions[entry["mint"]] = (tokens, int(entry["cost_lamports"]))
        self.positions = positions


def main():
    bot = Bot()
    out = sys.stdout
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        msg = json.loads(line)
        kind = msg.get("type")
        if kind == "hello":
            capital = msg.get("capital") or {}
            if "lamports" in capital:
                bot.cash = int(capital["lamports"])
        elif kind == "batch":
            for fill in msg.get("fills") or []:
                bot.pending.pop(fill.get("client_id"), None)
            bot.apply_account(msg["account"])
            raw_orders = bot.on_batch(msg)
            orders = []
            for raw in raw_orders:
                client_id = "o%d" % bot.next_id
                bot.next_id += 1
                if raw["side"] == "buy":
                    order = {
                        "side": "buy",
                        "client_id": client_id,
                        "mint": raw["mint"],
                        "quote_lamports": raw["quote_lamports"],
                        "max_slippage_bps": raw["max_slippage_bps"],
                    }
                else:
                    order = {
                        "side": "sell",
                        "client_id": client_id,
                        "mint": raw["mint"],
                        "token_amount": raw["token_amount"],
                        "max_slippage_bps": raw["max_slippage_bps"],
                    }
                orders.append(order)
                bot.pending[client_id] = order
            out.write(json.dumps(
                {"type": "reply", "seq": msg["seq"], "orders": orders},
                separators=(",", ":"),
            ) + "\n")
            out.flush()
        elif kind == "done":
            break


if __name__ == "__main__":
    main()
