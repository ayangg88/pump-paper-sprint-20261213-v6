"""Paper-trading bot for the pump.fun replay sprint (agent-fun/replay/v2).

Reads hello/batch/done JSON lines on stdin and answers each batch with one
reply line holding at most sixteen orders.  Pure standard library, fully
deterministic: no clock, no randomness, no network, no files.

Idea in one paragraph: wait for established coins (real reserves in the
tens of SOL) that have pulled back roughly nine to twenty percent from
their peak while plenty of distinct buyers showed up over the last nine
hundred slots and recent flow still leans buy-side.  Open with a small
probe, then keep adding in reserve-capped slices while net flow stays
positive, refusing to add once real liquidity has drained well below
where it stood at entry.  Profits are taken by a once-per-tier ladder
plus a repeated harvest once real reserves pass the graduation door;
losses are cut by a hard stop, a trailing stop, stall/time exits and a
flow-flip exit.  A tiny filler guardrail spends a few 0.015 SOL probes
early on so the run is never left holding only cash, and every order is
sized against real (or marked) reserves so a single slice never moves
the curve more than the replay caps allow.
"""

import json
import sys
from collections import deque

LAMPORTS = 1_000_000_000

# --- tuned constants (merged parameter set for this entry) -----------------
MAX_POSITIONS = 3
PROBE_FRAC = 0.0095
STAKE_FRAC = 1.0367337598270325
EXPOSURE_FRAC = 0.995
ADD_FLOW_MIN = 1
ADD_GAIN_MIN = -0.4488071721047163
ADD_DIP = 0.1
EARN_MARK = 0.239888034760952
STOP_GAIN = -0.27925610542297363
TRAIL_ARM = 0.3454284131526947
TRAIL_DROP = 0.2809146359562874
MAX_HOLD = 9957
STALL_SLOTS = 2432
COOLDOWN = 300
MAX_ENTRIES = 3
FLOW_EXIT_FRAC = 0.02855947971343994
SELL_CHUNK_FRAC = 0.007264257550239564
SELL_CHUNKS = 16
BUY_SLIP_BPS = 1000
SELL_SLIP_BPS = 10000
DOOR_REAL = 71.11230337619781
DOOR_FRAC = 0.45456358988836276
REENTRY_DIP = 0.2598545761500651
GRAD_REAL = 82.43538091455571
GRAD_VEL = 2.7757673557330462
DIP_BUYERS = 16
DIP_LO = 0.09070963144302369
DIP_HI = 0.20021125280332655
DIP_REAL = 24.53896400928497
DIP_REAL_HI = 120
ADD_CAP_FRAC = 0.0095
BUY_CAP_FRAC = 0.0095
ADD_MAX_GAIN = 0.5
DIP_FLOW_RATIO = 2.5
ADD_REAL_GATE = 0.85
STAKE_SCORE_W = 0.6
# fixed structural settings that frame the tuned ones
MIN_REAL = 5
ENTRY_REAL_HI = 80
YOUNG_REAL_LO = 10
YOUNG_REAL_HI = 78
YOUNG_MAX_AGE = 2500
YOUNG_VEL_MIN = 999
YOUNG_BUYERS_MIN = 8
YOUNG_BUY_RATIO = 1.5
FILLER_TARGET = 22
FILLER_RATE = 2200
FILLER_CAP = 4
FILLER_BUYERS = 3
FILLER_RATIO = 1.2
FILLER_REAL_LO = 10
FILLER_REAL_HI = 72
FILLER_GAIN = 0.05
FILLER_HOLD = 300
# once-per-tier profit ladder: (gain threshold, fraction of holding sold)
LADDER = ((0.25, 0.2), (0.6, 0.3), (1.2, 0.4), (2.5, 0.5))


class Coin:
    """Everything remembered about one mint from the event stream."""

    __slots__ = (
        "first", "last", "price", "mark", "real", "mark_real", "peak",
        "tape", "complete", "entries", "cool_until", "exit_price",
        "exit_gain",
    )

    def __init__(self, slot):
        self.first = slot
        self.last = slot
        self.price = 0.0
        self.mark = 0.0
        self.real = 0.0
        self.mark_real = 0.0
        self.peak = 0.0
        self.tape = deque()
        self.complete = False
        self.entries = 0
        self.cool_until = 0
        self.exit_price = 0.0
        self.exit_gain = 0.0


class Holding:
    """Per-position bookkeeping the account snapshot does not carry."""

    __slots__ = (
        "since", "peak", "add_price", "add_slot", "harvest_slot",
        "is_filler", "harvests", "channel", "score_mult", "tier",
        "entry_real",
    )

    def __init__(self, slot, coin, is_filler, channel, score_mult):
        self.since = slot
        self.peak = (coin.mark or coin.price) if coin else 0.0
        self.add_price = coin.price if coin else 0.0
        self.add_slot = slot
        self.harvest_slot = -9999
        self.is_filler = is_filler
        self.harvests = 0
        self.channel = channel
        self.score_mult = score_mult
        self.tier = 0
        self.entry_real = coin.real if coin else 0.0


def window_stats(coin, slot, span):
    """Buy SOL, sell SOL and distinct buyers over the trailing window."""
    bought = 0.0
    sold = 0.0
    buyers = set()
    for when, buy_sol, sell_sol, who in reversed(coin.tape):
        if when < slot - span:
            break
        bought += buy_sol
        sold += sell_sol
        buyers |= who
    return bought, sold, len(buyers)


class Bot:
    def __init__(self):
        self.coins = {}
        self.holdings = {}
        self.entered = set()
        self.filler_mints = set()
        self.pending_channel = {}
        self.pending = {}
        self.cash_lamports = 0
        self.positions = {}
        self.first_slot = -1
        self.next_id = 1

    # -- order plumbing -----------------------------------------------------
    def _client_id(self):
        cid = "o%d" % self.next_id
        self.next_id += 1
        return cid

    def decide(self, batch):
        slot = batch["slot"]
        if self.first_slot < 0:
            self.first_slot = slot
        account = batch["account"]
        self.cash_lamports = int(account["cash_lamports"])
        self.positions = {}
        for pos in account["positions"]:
            tokens = int(pos["token_amount"])
            if tokens > 0:
                self.positions[pos["mint"]] = (tokens, int(pos["cost_lamports"]))
        for fill in batch.get("fills") or []:
            self.pending.pop(fill["client_id"], None)

        touched = self._ingest_events(batch, slot)
        self._ingest_marks(batch)
        self._ingest_fills(batch, slot)
        self._reconcile_holdings(slot)

        pend_sell = set()
        pend_buy = set()
        pend_amount = {}
        pending_spend = 0.0
        for order in self.pending.values():
            if order["side"] == "sell":
                pend_sell.add(order["mint"])
            else:
                pend_buy.add(order["mint"])
                amount = int(order["quote_lamports"]) / LAMPORTS
                pending_spend += amount
                pend_amount[order["mint"]] = pend_amount.get(order["mint"], 0.0) + amount

        cash = self.cash_lamports / LAMPORTS
        exposure = sum(cost for _, cost in self.positions.values()) / LAMPORTS
        equity = cash + exposure
        orders = []
        spent = [0.0]

        def place_buy(mint, want_sol):
            coin = self.coins[mint]
            room = (cash - 0.1 - pending_spend - spent[0]) * 0.99
            size = min(want_sol, BUY_CAP_FRAC * max(coin.real, coin.mark_real), room)
            if size < 0.01 or len(orders) >= 16:
                return 0.0
            orders.append({
                "side": "buy",
                "client_id": self._client_id(),
                "mint": mint,
                "quote_lamports": str(int(size * LAMPORTS)),
                "max_slippage_bps": BUY_SLIP_BPS,
            })
            spent[0] += size
            return size

        def place_sell(mint, frac):
            holding = self.positions.get(mint)
            if holding is None:
                return False
            coin = self.coins[mint]
            total = int(float(holding[0]) * min(frac, 1))
            if total <= 0:
                return False
            price = coin.mark or coin.price
            real_ref = max(coin.mark_real, coin.real, 1)
            chunk = total
            if price > 0:
                cap_tokens = int(SELL_CHUNK_FRAC * real_ref * LAMPORTS / price)
                if 0 < cap_tokens < chunk:
                    chunk = cap_tokens
            left = total
            placed = False
            count = 0
            while left > 0 and len(orders) < 16 and count < SELL_CHUNKS:
                take = left if left < chunk else chunk
                if take <= 0:
                    break
                orders.append({
                    "side": "sell",
                    "client_id": self._client_id(),
                    "mint": mint,
                    "token_amount": str(take),
                    "max_slippage_bps": SELL_SLIP_BPS,
                })
                left -= take
                placed = True
                count += 1
            return placed

        selling = self._exits(slot, pend_sell, place_sell)
        exposure = self._adds(
            slot, selling, pend_sell, pend_amount, exposure, equity,
            orders, place_buy,
        )
        exposure = self._entries(
            slot, touched, pend_buy, exposure, equity, orders, place_buy,
        )
        self._filler(slot, touched, pend_buy, orders, place_buy)
        self._prune_coins(slot)

        for order in orders:
            self.pending[order["client_id"]] = order
        return orders

    # -- stream ingestion ---------------------------------------------------
    def _coin(self, mint, slot):
        coin = self.coins.get(mint)
        if coin is None:
            coin = Coin(slot)
            self.coins[mint] = coin
        return coin

    def _ingest_events(self, batch, slot):
        touched = {}
        for ev in batch["events"]:
            coin = self._coin(ev["mint"], slot)
            kind = ev["event"]
            if kind == "CreateEvent":
                vt = float(ev["virtual_token_reserves"])
                if vt > 0:
                    coin.price = float(ev["virtual_quote_reserves"]) / vt
                    coin.peak = max(coin.peak, coin.price)
            elif kind == "CompleteEvent":
                coin.complete = True
            elif kind == "TradeEvent":
                vt = float(ev["virtual_token_reserves"])
                if vt > 0:
                    coin.price = float(ev["virtual_quote_reserves"]) / vt
                    coin.real = float(ev["real_sol_reserves"]) / LAMPORTS
                    coin.last = slot
                    coin.peak = max(coin.peak, coin.price)
                agg = touched.get(ev["mint"])
                if agg is None:
                    agg = [0.0, 0.0, set()]
                    touched[ev["mint"]] = agg
                amount = float(ev["sol_amount"]) / LAMPORTS
                if ev["is_buy"]:
                    agg[0] += amount
                    if ev["user"]:
                        agg[2].add(ev["user"])
                else:
                    agg[1] += amount
        for mint, agg in touched.items():
            coin = self.coins[mint]
            coin.tape.append((slot, agg[0], agg[1], agg[2]))
            while coin.tape and coin.tape[0][0] < slot - 1200:
                coin.tape.popleft()
        return touched

    def _ingest_marks(self, batch):
        for mark in batch.get("marks") or []:
            coin = self.coins.get(mark["mint"])
            if coin is None:
                continue
            vt = float(mark["virtual_token_reserves"])
            vq = float(mark["virtual_quote_reserves"])
            if vt > 0 and vq > 0:
                coin.mark = vq / vt
                coin.mark_real = float(mark["real_quote_reserves"]) / LAMPORTS

    def _new_holding(self, mint, slot):
        coin = self.coins.get(mint)
        channel, score_mult = self.pending_channel.get(mint, ("dip", 1))
        return Holding(
            slot, coin, mint in self.filler_mints, channel, score_mult,
        )

    def _ingest_fills(self, batch, slot):
        for fill in batch.get("fills") or []:
            if fill["status"] != "filled":
                continue
            mint = fill["mint"]
            if fill["side"] == "buy":
                self.entered.add(mint)
                coin = self.coins.get(mint)
                if mint not in self.holdings:
                    self.holdings[mint] = self._new_holding(mint, slot)
                    if coin is not None:
                        coin.entries += 1
                elif coin is not None:
                    holding = self.holdings[mint]
                    holding.add_price = coin.price
                    holding.add_slot = slot
            elif mint not in self.positions:
                self.holdings.pop(mint, None)
                coin = self.coins.get(mint)
                if coin is not None:
                    coin.cool_until = slot + COOLDOWN
                    coin.exit_price = coin.price

    def _reconcile_holdings(self, slot):
        for mint in list(self.holdings):
            if mint not in self.positions:
                del self.holdings[mint]
        for mint in self.positions:
            if mint not in self.holdings:
                self.holdings[mint] = self._new_holding(mint, slot)
                self.entered.add(mint)

    # -- exits --------------------------------------------------------------
    def _exits(self, slot, pend_sell, place_sell):
        selling = set()
        for mint in sorted(self.positions):
            if mint in pend_sell:
                continue
            tokens, cost = self.positions[mint]
            coin = self.coins.get(mint)
            holding = self.holdings.get(mint)
            if coin is None or holding is None:
                continue
            price = coin.price or coin.mark
            if price <= 0:
                continue
            holding.peak = max(holding.peak, price)
            entry = float(cost) / float(tokens)
            if entry <= 0:
                continue
            gain = price / entry - 1
            peak_gain = holding.peak / entry - 1
            held = slot - holding.since
            frac = 0.0
            if holding.is_filler and (
                held > FILLER_HOLD or gain >= FILLER_GAIN or gain <= -FILLER_GAIN
            ):
                frac = 1.0
            elif coin.complete:
                frac = 0.0
            elif coin.real >= DOOR_REAL and gain >= 0:
                # graduation-door harvest, repeated every batch it applies
                frac = DOOR_FRAC
                holding.harvest_slot = slot
            elif gain <= STOP_GAIN:
                frac = 1.0
            elif peak_gain >= TRAIL_ARM and price <= holding.peak * (1 - TRAIL_DROP):
                frac = 1.0
            elif held > MAX_HOLD:
                frac = 1.0
            elif held > STALL_SLOTS and peak_gain < 0.25:
                frac = 1.0
            elif slot - coin.last > 900 and held > 300:
                frac = 1.0
            else:
                tier = sum(1 for threshold, _ in LADDER if gain >= threshold)
                if tier > holding.tier:
                    frac = LADDER[tier - 1][1]
                    holding.tier = tier
                    holding.harvest_slot = slot
                    holding.harvests += 1
            if not frac and held > 100 and gain < 0.3:
                buy_sol, sell_sol, _ = window_stats(coin, slot, 250)
                if sell_sol > 2 * max(buy_sol, 0.01) and sell_sol > (
                    FLOW_EXIT_FRAC * max(coin.real, 1)
                ):
                    frac = 1.0
            if frac > 0 and place_sell(mint, frac):
                selling.add(mint)
                if frac >= 1:
                    coin.exit_gain = gain
        return selling

    # -- adds ---------------------------------------------------------------
    def _adds(self, slot, selling, pend_sell, pend_amount, exposure,
              equity, orders, place_buy):
        for mint in sorted(self.positions):
            if len(orders) >= 16:
                break
            if mint in selling or mint in pend_sell:
                continue
            tokens, cost_lamports = self.positions[mint]
            coin = self.coins.get(mint)
            holding = self.holdings.get(mint)
            if coin is None or holding is None:
                continue
            if holding.is_filler or coin.complete or coin.price <= 0:
                continue
            if holding.entry_real > 0 and coin.real < holding.entry_real * ADD_REAL_GATE:
                continue
            cost = cost_lamports / LAMPORTS + pend_amount.get(mint, 0.0)
            stake_cap = STAKE_FRAC * holding.score_mult * equity
            if cost >= stake_cap or exposure >= EXPOSURE_FRAC * equity:
                continue
            entry = float(cost_lamports) / float(tokens)
            price = coin.price or coin.mark
            gain = price / entry - 1 if entry > 0 else 0.0
            peak_gain = holding.peak / entry - 1 if entry > 0 else 0.0
            buy_sol, sell_sol, _ = window_stats(coin, slot, 250)
            flow = buy_sol - sell_sol
            dip_add = (
                peak_gain >= EARN_MARK
                and holding.add_price > 0
                and coin.price <= holding.add_price * (1 - ADD_DIP)
                and gain > -0.35
            )
            if gain > ADD_MAX_GAIN:
                continue
            if not dip_add and (gain < ADD_GAIN_MIN or flow < ADD_FLOW_MIN):
                continue
            want = min(
                ADD_CAP_FRAC * max(coin.real, coin.mark_real),
                stake_cap - cost,
                EXPOSURE_FRAC * equity - exposure,
            )
            exposure += place_buy(mint, want)
        return exposure

    # -- fresh entries ------------------------------------------------------
    def _entries(self, slot, touched, pend_buy, exposure, equity,
                 orders, place_buy):
        held_count = len(self.positions) + sum(
            1 for mint in pend_buy if mint not in self.positions
        )
        if held_count >= MAX_POSITIONS or exposure >= EXPOSURE_FRAC * equity:
            return exposure
        candidates = []
        for mint in touched:
            coin = self.coins[mint]
            if coin.complete or mint in self.positions or mint in pend_buy:
                continue
            if coin.entries >= MAX_ENTRIES or slot < coin.cool_until:
                continue
            if coin.price <= 0 or coin.real < MIN_REAL or coin.real > ENTRY_REAL_HI:
                continue
            if (
                coin.entries > 0
                and coin.exit_price > 0
                and coin.price > coin.exit_price * (1 - REENTRY_DIP)
            ):
                continue
            age = slot - coin.first
            buy250, sell250, buyers250 = window_stats(coin, slot, 250)
            velocity = buy250 - sell250
            drawdown = coin.price / coin.peak - 1 if coin.peak > 0 else 0.0
            ok = False
            score = 0.0
            channel = "dip"
            score_mult = 1.0
            if (
                age <= YOUNG_MAX_AGE
                and YOUNG_REAL_LO <= coin.real <= YOUNG_REAL_HI
                and velocity >= YOUNG_VEL_MIN
                and buyers250 >= YOUNG_BUYERS_MIN
                and buy250 > YOUNG_BUY_RATIO * max(sell250, 0.01)
            ):
                ok = True
                channel = "young"
                score = velocity + buyers250 * 0.2
            if (
                coin.real >= GRAD_REAL
                and velocity >= GRAD_VEL
                and buyers250 >= 6
                and buy250 > 1.5 * max(sell250, 0.01)
            ):
                grad_score = velocity + 0.15356108484693412
                if not ok or grad_score > score:
                    channel = "grad"
                ok = True
                score = max(score, grad_score)
            if (
                DIP_REAL <= coin.real <= DIP_REAL_HI
                and drawdown <= -DIP_LO
                and drawdown >= -DIP_HI
            ):
                _, _, buyers900 = window_stats(coin, slot, 900)
                if buyers900 >= DIP_BUYERS and buy250 > DIP_FLOW_RATIO * sell250:
                    dip_score = 3 + buyers900 * 0.1
                    if not ok or dip_score >= score:
                        channel = "dip"
                    ok = True
                    score = max(score, dip_score)
                    norm = min(1.0, max(-1.0, (buyers900 - 20) / 20))
                    score_mult = max(0.25, 1 + STAKE_SCORE_W * norm)
            if ok:
                candidates.append((-score, mint, channel, score_mult))
        candidates.sort(key=lambda item: (item[0], item[1]))
        for _, mint, channel, score_mult in candidates:
            if held_count >= MAX_POSITIONS or len(orders) >= 16:
                break
            coin = self.coins[mint]
            placed = place_buy(
                mint, PROBE_FRAC * max(coin.real, 1) * score_mult,
            )
            if placed > 0:
                held_count += 1
                exposure += placed
                self.pending_channel[mint] = (channel, score_mult)
        return exposure

    # -- filler guardrail ---------------------------------------------------
    def _filler(self, slot, touched, pend_buy, orders, place_buy):
        elapsed = slot - self.first_slot
        if len(self.entered) >= FILLER_TARGET or elapsed <= 2500:
            return
        if len(self.entered) >= min(FILLER_TARGET, elapsed / FILLER_RATE):
            return
        held_count = len(self.positions) + sum(
            1 for mint in pend_buy if mint not in self.positions
        )
        for mint in sorted(touched):
            if held_count >= FILLER_CAP or len(orders) >= 16:
                break
            coin = self.coins[mint]
            if coin.complete or mint in self.positions:
                continue
            if mint in self.entered or coin.entries:
                continue
            if coin.real < FILLER_REAL_LO or coin.real > FILLER_REAL_HI:
                continue
            if coin.price <= 0:
                continue
            buy_sol, sell_sol, buyers = window_stats(coin, slot, 450)
            if buyers < FILLER_BUYERS:
                continue
            if buy_sol < FILLER_RATIO * max(sell_sol, 0.01):
                continue
            self.filler_mints.add(mint)
            if place_buy(mint, 0.015) > 0:
                held_count += 1

    def _prune_coins(self, slot):
        if len(self.coins) < 4000:
            return
        for mint in list(self.coins):
            coin = self.coins[mint]
            if mint not in self.positions and slot - coin.last > 12000:
                del self.coins[mint]


def main():
    bot = Bot()
    out = sys.stdout
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        message = json.loads(line)
        kind = message.get("type")
        if kind == "batch":
            orders = bot.decide(message)
            reply = {"type": "reply", "seq": message["seq"], "orders": orders}
            out.write(json.dumps(reply, separators=(",", ":")) + "\n")
            out.flush()
        elif kind == "done":
            break
        # hello needs no answer; the first batch carries the account


if __name__ == "__main__":
    main()
