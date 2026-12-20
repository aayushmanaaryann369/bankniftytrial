"""
Paper Trader for Nifty 50 Swarm Arbitrage Bot
Handles both BUY and SELL option trades with different exit logic.

BUY exits: TSL OR strong reversal signal — whichever triggers first, immediate exit.
SELL exits: TSL OR strong reversal signal — but only after 1 hour from entry.

Exit LTP monitoring:
  PRIMARY: WebSocket state cache (real-time, checked every 3s)
  BACKUP:  REST API (real market prices, slight lag — logged when used)
"""

import asyncio
import logging
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Optional, Dict

import aiohttp

from memory_manager import SwarmMemoryManager
from trade_decision_engine import FinalVerdict

IST = timezone(timedelta(hours=5, minutes=30))
logger = logging.getLogger("SWARM.PaperTrader")


@dataclass
class ActiveTrade:
    trade_type: str       # "BUY" or "SELL"
    direction: str        # "BULL" or "BEAR"
    option_type: str      # "CE" or "PE"
    strike_price: int
    instrument_key: str
    entry_price: float
    entry_time: datetime
    entry_reason: str
    arb_context: str
    group_scores: Dict

    # Tracking
    trough: float = 0.0          # Lowest price seen (for SELL)
    peak: float = 0.0            # Highest price seen (for BUY)
    trailing_sl: Optional[float] = None

    # Reversal tracking
    reversal_tick_count: int = 0

    # Logging / lifecycle tracking
    seq: int = 0                 # Daily trade sequence number
    hold_log_count: int = 0      # Ticks since last HOLD mark-to-market log


class PaperTrader:
    """Executes paper trades for both BUY and SELL options.
    Tracks TSL, reversal signals, and logs to PostgreSQL."""

    # BUY trade parameters
    BUY_HARD_SL_PCT = 0.30         # 30% of premium = hard stop loss
    BUY_TRAIL_ACTIVATE_PCT = 0.20  # Activate trail at 20% gain
    BUY_TRAIL_DISTANCE_PCT = 0.12  # Trail 12% below peak
    BUY_FORCE_EXIT_TIME = "15:20:00"

    # SELL trade parameters
    SELL_PHASE3_TRAIL_PCT = 0.12   # 12% above trough (base TSL from entry)
    SELL_PHASE4_TRAIL_PCT = 0.08   # 8% above trough when profit >= 30%
    SELL_PHASE5_TARGET_PCT = 0.50  # Hard exit at 50% premium decay
    SELL_FORCE_EXIT_TIME = "15:20:00"
    SELL_MIN_HOLD_SECONDS = 3600   # 1 hour lock
    SELL_CATASTROPHIC_SL_PCT = 1.50  # 150% premium spike = 2.5× entry (black swan only)
    # At lock expiry, if premium is above entry (in loss), cap the TSL anchor to
    # entry_price so the TSL is set from entry, not from a historical dip during lock.
    # This prevents the lock from masking a large adverse move and exiting far in loss.
    SELL_LOCK_EXPIRY_RESET_TROUGH = True

    # Reversal settings
    REVERSAL_CONFIRMATION_TICKS = 7  # Must hold for 7 consecutive checks
    REVERSAL_MIN_SCORE = 15          # Combined group score needed

    # OTM strike selection for SELL
    SELL_PREMIUM_MIN = 30.0
    SELL_PREMIUM_MAX = 200.0

    def __init__(self, access_token: str, resolver, lot_size: int = 65,
                 state_cache: Optional[Dict] = None, ws_engine = None):
        self.access_token = access_token
        self.resolver = resolver
        self.lot_size = lot_size
        self.state_cache = state_cache or {}  # WS state cache reference
        self.ws_engine = ws_engine
        self.mem = SwarmMemoryManager()

        # Active positions
        self.buy_trade: Optional[ActiveTrade] = None
        self.sell_trade: Optional[ActiveTrade] = None

        # HTTP session for REST LTP polling (created on demand)
        self._http_session: Optional[aiohttp.ClientSession] = None
        self._last_rest_call: Dict[str, datetime] = {}

        # Poll tasks
        self._buy_poll_task: Optional[asyncio.Task] = None
        self._sell_poll_task: Optional[asyncio.Task] = None

        # Asyncio locks to prevent race conditions between
        # REST poll tasks and main evaluation loop
        self._buy_lock = asyncio.Lock()
        self._sell_lock = asyncio.Lock()

        # ---- Daily tracking (for DAY STATS + EOD summary) ----
        self._trade_seq = 0               # increments on each entry
        self.day_records: list = []       # closed-trade records for the day
        self._eod_summary_done = False     # one-shot EOD summary guard
        self._day_key = datetime.now(IST).date()

    @staticmethod
    def _fmt_hold(seconds: float) -> str:
        """Format a duration in seconds as HH:MM:SS."""
        seconds = int(max(0, seconds))
        h, rem = divmod(seconds, 3600)
        m, s = divmod(rem, 60)
        return f"{h:02d}:{m:02d}:{s:02d}"

    def _record_and_log_day_stats(self, trade: "ActiveTrade", exit_price: float,
                                  pnl: float, reason: str, exit_dt: datetime):
        """Append a closed trade to the day log and emit a running DAY STATS line."""
        self.day_records.append({
            "seq": trade.seq,
            "type": trade.trade_type,
            "option_type": trade.option_type,
            "strike": trade.strike_price,
            "entry_time": trade.entry_time,
            "exit_time": exit_dt,
            "entry_price": trade.entry_price,
            "exit_price": exit_price,
            "pnl": pnl,
            "exit_reason": reason,
        })
        wins = sum(1 for r in self.day_records if r["pnl"] > 0)
        losses = sum(1 for r in self.day_records if r["pnl"] <= 0)
        realized = sum(r["pnl"] for r in self.day_records)
        logger.info(
            f"DAY STATS | Trades:{len(self.day_records)} Wins:{wins} "
            f"Losses:{losses} | Realized PnL:Rs.{realized:+.2f}"
        )

    def log_eod_summary(self, index_close: float = 0.0,
                        day_high: float = 0.0, day_low: float = 0.0):
        """Emit the once-per-day end-of-day summary block at ~15:30 IST."""
        if self._eod_summary_done:
            return
        self._eod_summary_done = True

        recs = self.day_records
        total = len(recs)
        wins = sum(1 for r in recs if r["pnl"] > 0)
        losses = total - wins
        win_pct = (wins / total * 100) if total else 0.0
        gross = sum(r["pnl"] for r in recs)
        buy_recs = [r for r in recs if r["type"] == "BUY"]
        sell_recs = [r for r in recs if r["type"] == "SELL"]
        buy_pnl = sum(r["pnl"] for r in buy_recs)
        sell_pnl = sum(r["pnl"] for r in sell_recs)
        rng = (day_high - day_low) if (day_high and day_low) else 0.0

        lines = []
        lines.append("")
        lines.append("╔" + "═" * 56 + "╗")
        lines.append(f"║   END OF DAY SUMMARY — {self._day_key} (IST)".ljust(57) + "║")
        lines.append("╠" + "═" * 56 + "╣")
        if index_close:
            lines.append(f"║ Index Close: {index_close:.1f}  Range: {day_low:.0f}-{day_high:.0f} ({rng:.0f}p)".ljust(57) + "║")
        lines.append(f"║ Trades:{total}  Wins:{wins}  Losses:{losses}  Win%:{win_pct:.1f}".ljust(57) + "║")
        lines.append(f"║ BUY : {len(buy_recs)} trades  PnL:Rs.{buy_pnl:+.2f}".ljust(57) + "║")
        lines.append(f"║ SELL: {len(sell_recs)} trades  PnL:Rs.{sell_pnl:+.2f}".ljust(57) + "║")
        lines.append(f"║ GROSS PnL: Rs.{gross:+.2f}".ljust(57) + "║")
        if recs:
            best = max(recs, key=lambda r: r["pnl"])
            worst = min(recs, key=lambda r: r["pnl"])
            lines.append(f"║ Best : #{best['seq']} {best['option_type']}{best['strike']} Rs.{best['pnl']:+.2f}".ljust(57) + "║")
            lines.append(f"║ Worst: #{worst['seq']} {worst['option_type']}{worst['strike']} Rs.{worst['pnl']:+.2f}".ljust(57) + "║")
            lines.append("╠" + "═" * 56 + "╣")
            lines.append("║ Trade Log:".ljust(57) + "║")
            for r in recs:
                t = r["entry_time"].strftime("%H:%M")
                lines.append(
                    f"║  #{r['seq']} {t} {r['option_type']}{r['strike']} "
                    f"Rs.{r['pnl']:+.0f} {r['exit_reason'][:18]}".ljust(57) + "║"
                )
        lines.append("╚" + "═" * 56 + "╝")
        logger.info("\n".join(lines))

    @property
    def has_active_buy(self) -> bool:
        return self.buy_trade is not None

    @property
    def has_active_sell(self) -> bool:
        return self.sell_trade is not None

    async def _ensure_session(self):
        if not self._http_session or self._http_session.closed:
            self._http_session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=3)
            )

    async def enter_trade(self, verdict: FinalVerdict, index_ltp: float,
                          state_cache: Dict) -> bool:
        """Execute paper trade entry based on verdict."""
        if verdict.trade_type == "BUY":
            return await self._enter_buy(verdict, index_ltp, state_cache)
        elif verdict.trade_type == "SELL":
            return await self._enter_sell(verdict, index_ltp, state_cache)
        return False

    async def _enter_buy(self, verdict: FinalVerdict, index_ltp: float,
                         state_cache: Dict) -> bool:
        """BUY entry: ATM or 1-strike OTM."""
        async with self._buy_lock:
            if self.buy_trade:
                return False

            atm = round(index_ltp / 100) * 100

            # For BUY: use ATM or 1 OTM for maximum delta exposure
            strikes_to_try = [atm]
            if verdict.option_type == "CE":
                strikes_to_try.append(atm + 100)  # 1 OTM for CE
            else:
                strikes_to_try.append(atm - 100)  # 1 OTM for PE

            for strike in strikes_to_try:
                # Dynamic Subscription check: if target strike moves beyond originally subscribed ATM+-5
                if strike not in self.resolver.subscribed_strikes:
                    ce_key = self.resolver.get_option_key(strike, "CE")
                    pe_key = self.resolver.get_option_key(strike, "PE")
                    if ce_key and pe_key:
                        logger.info(f"Target BUY strike {strike} is outside ATM±5. Sending dynamic WS subscription request...")
                        if self.ws_engine:
                            subscribed = await self.ws_engine.subscribe([ce_key, pe_key], mode="full_d30")
                            if subscribed:
                                self.resolver.subscribed_strikes.add(strike)
                                logger.info(f"Successfully subscribed dynamically to strike {strike}. Waiting 1s for ticks...")
                                await asyncio.sleep(1.0)
                            else:
                                logger.warning(f"Dynamic subscription failed for strike {strike}. Skipping trade.")
                                continue
                        else:
                            logger.warning(f"No WS engine reference to subscribe strike {strike}. Skipping trade.")
                            continue
                    else:
                        continue

                key = self.resolver.get_option_key(strike, verdict.option_type)
                if not key:
                    continue

                # Get LTP from WebSocket cache first (real data)
                cached = state_cache.get(key, {})
                entry_price = float(cached.get("ltp", 0))

                if entry_price <= 0:
                    # Fallback: REST fetch
                    entry_price = await self._fetch_ltp(key)

                if entry_price and entry_price > 0:
                    self._trade_seq += 1
                    entry_dt = datetime.now(IST)
                    self.buy_trade = ActiveTrade(
                        trade_type="BUY",
                        direction=verdict.direction,
                        option_type=verdict.option_type,
                        strike_price=strike,
                        instrument_key=key,
                        entry_price=entry_price,
                        entry_time=entry_dt,
                        entry_reason=verdict.reasoning,
                        arb_context=verdict.arb_context,
                        group_scores=verdict.group_scores,
                        peak=entry_price,
                        trough=entry_price,
                        seq=self._trade_seq,
                    )

                    sl_price = entry_price * (1 - self.BUY_HARD_SL_PCT)
                    logger.info(f"🎯 BUY ENTRY: {verdict.option_type} {strike} @ {entry_price:.2f} "
                                 f"| SL={sl_price:.2f}")
                    logger.info(
                        f"═══ TRADE_OPEN #{self._trade_seq} ═══ BUY {verdict.option_type} "
                        f"{strike} @ {entry_price:.2f} | Lot:{self.lot_size} | SL:{sl_price:.2f} "
                        f"| Dir:{verdict.direction} | Entry IST:{entry_dt.strftime('%H:%M:%S')} "
                        f"| Reason:{verdict.reasoning[:60]}"
                    )

                    # Start poll for exit monitoring
                    self._buy_poll_task = asyncio.create_task(
                        self._poll_buy_exit()
                    )
                    return True

            logger.warning(f"BUY entry failed: no valid strike near ATM={atm}")
            return False

    async def _enter_sell(self, verdict: FinalVerdict, index_ltp: float,
                          state_cache: Dict) -> bool:
        """SELL entry: 2-4 strikes OTM, premium Rs.30-200."""
        async with self._sell_lock:
            if self.sell_trade:
                return False

            atm = round(index_ltp / 100) * 100
            direction_mult = -1 if verdict.option_type == "PE" else 1

            for offset in range(2, 6):
                strike = atm + direction_mult * offset * 100
                # Dynamic Subscription check: if target strike moves beyond originally subscribed ATM+-5
                if strike not in self.resolver.subscribed_strikes:
                    ce_key = self.resolver.get_option_key(strike, "CE")
                    pe_key = self.resolver.get_option_key(strike, "PE")
                    if ce_key and pe_key:
                        logger.info(f"Target SELL strike {strike} is outside ATM±5. Sending dynamic WS subscription request...")
                        if self.ws_engine:
                            subscribed = await self.ws_engine.subscribe([ce_key, pe_key], mode="full_d30")
                            if subscribed:
                                self.resolver.subscribed_strikes.add(strike)
                                logger.info(f"Successfully subscribed dynamically to strike {strike}. Waiting 1s for ticks...")
                                await asyncio.sleep(1.0)
                            else:
                                logger.warning(f"Dynamic subscription failed for strike {strike}. Skipping trade.")
                                continue
                        else:
                            logger.warning(f"No WS engine reference to subscribe strike {strike}. Skipping trade.")
                            continue
                    else:
                        continue

                key = self.resolver.get_option_key(strike, verdict.option_type)
                if not key:
                    continue

                # Get premium from cache
                cached = state_cache.get(key, {})
                premium = float(cached.get("ltp", 0))

                if premium <= 0:
                    premium = await self._fetch_ltp(key)

                if premium is None or premium <= 0:
                    continue

                if premium > self.SELL_PREMIUM_MAX:
                    continue
                if premium < self.SELL_PREMIUM_MIN:
                    break  # Further OTM will be cheaper

                if self.SELL_PREMIUM_MIN <= premium <= self.SELL_PREMIUM_MAX:
                    self._trade_seq += 1
                    entry_dt = datetime.now(IST)
                    self.sell_trade = ActiveTrade(
                        trade_type="SELL",
                        direction=verdict.direction,
                        option_type=verdict.option_type,
                        strike_price=strike,
                        instrument_key=key,
                        entry_price=premium,
                        entry_time=entry_dt,
                        entry_reason=verdict.reasoning,
                        arb_context=verdict.arb_context,
                        group_scores=verdict.group_scores,
                        trough=premium,
                        peak=premium,
                        seq=self._trade_seq,
                    )

                    tsl_base = premium * (1 + self.SELL_PHASE3_TRAIL_PCT)
                    logger.info(f"🎯 SELL ENTRY: {verdict.option_type} {strike} @ {premium:.2f} "
                                 f"| TSL_Base={tsl_base:.2f}")
                    logger.info(
                        f"═══ TRADE_OPEN #{self._trade_seq} ═══ SELL {verdict.option_type} "
                        f"{strike} @ {premium:.2f} | Lot:{self.lot_size} | TSL_Base:{tsl_base:.2f} "
                        f"| Dir:{verdict.direction} | Entry IST:{entry_dt.strftime('%H:%M:%S')} "
                        f"| Reason:{verdict.reasoning[:60]}"
                    )

                    self._sell_poll_task = asyncio.create_task(
                        self._poll_sell_exit()
                    )
                    return True

            logger.warning(f"SELL entry failed: no viable OTM strike")
            return False

    # ---- BUY Exit Monitoring ----

    def _get_ws_ltp(self, instrument_key: str) -> Optional[float]:
        """Get LTP from WebSocket state cache.
        Returns real market price from WS directly, or None if missing."""
        entry = self.state_cache.get(instrument_key, {})
        ltp = float(entry.get("ltp", 0))
        if ltp > 0:
            return ltp
        return None

    async def _get_exit_ltp(self, instrument_key: str) -> Optional[float]:
        """Get real market LTP for exit monitoring.
        Primary: WebSocket cache (real-time).
        Backup: REST API (real market price, slight lag — logged)."""
        # Try WS first
        ltp = self._get_ws_ltp(instrument_key)
        if ltp is not None:
            return ltp

        # REST fallback — real market data, just with slight lag
        ltp = await self._fetch_ltp(instrument_key)
        if ltp and ltp > 0:
            logger.info(f"⚠ Using REST LTP for {instrument_key}: {ltp:.2f} (WS cache stale/missing)")
            return ltp
        return None

    async def _poll_buy_exit(self):
        """Poll every 3s for BUY trade exit.
        Exit if: TSL hit OR strong reversal signal (immediate, no time lock).
        Uses WS cache as primary, REST as logged backup."""
        consecutive_failures = 0

        while self.buy_trade:
            await asyncio.sleep(3.0)
            trade = self.buy_trade
            if not trade:
                break

            ltp = await self._get_exit_ltp(trade.instrument_key)
            if ltp is None or ltp == 0:
                consecutive_failures += 1
                if consecutive_failures >= 20:
                    logger.critical("BUY: 60s price blindness (WS+REST). Force exit.")
                    await self._exit_buy(trade.peak, "Price_Unrecoverable")
                    break
                continue
            consecutive_failures = 0

            trade.peak = max(trade.peak, ltp)

            # Periodic HOLD mark-to-market log (~every 30s)
            trade.hold_log_count += 1
            if trade.hold_log_count >= 10:
                trade.hold_log_count = 0
                mtm = (ltp - trade.entry_price) * self.lot_size
                held = self._fmt_hold((datetime.now(IST) - trade.entry_time).total_seconds())
                tsl_str = f"{trade.trailing_sl:.2f}" if trade.trailing_sl else "-"
                logger.info(
                    f"HOLD #{trade.seq} BUY {trade.option_type} {trade.strike_price} "
                    f"| LTP:{ltp:.2f} | MTM:Rs.{mtm:+.2f} | Peak:{trade.peak:.2f} "
                    f"| Held:{held} | TSL:{tsl_str}"
                )

            # Hard SL: 30% loss
            sl_price = trade.entry_price * (1 - self.BUY_HARD_SL_PCT)
            if ltp <= sl_price:
                await self._exit_buy(ltp, f"Hard_SL @ {ltp:.2f} (SL={sl_price:.2f})")
                break

            # Trailing SL
            gain_pct = (ltp - trade.entry_price) / trade.entry_price
            if gain_pct >= self.BUY_TRAIL_ACTIVATE_PCT:
                tsl = trade.peak * (1 - self.BUY_TRAIL_DISTANCE_PCT)
                if trade.trailing_sl is None or tsl > trade.trailing_sl:
                    trade.trailing_sl = tsl
                if ltp <= trade.trailing_sl:
                    await self._exit_buy(ltp, f"TSL @ {ltp:.2f} (Trail={trade.trailing_sl:.2f})")
                    break

            # Force exit time
            now_t = datetime.now(IST).strftime("%H:%M:%S")
            if now_t >= self.BUY_FORCE_EXIT_TIME:
                await self._exit_buy(ltp, "Force_Exit_1520")
                break

    async def check_buy_reversal(self, net_score: int, group_directions: list):
        """Called from main loop to check reversal for BUY trade.
        Immediate exit if reversal confirmed (no time lock for BUY)."""
        trade = self.buy_trade
        if not trade:
            return

        adverse = False
        if trade.direction == "BULL" and net_score <= -self.REVERSAL_MIN_SCORE:
            bear_count = sum(1 for d in group_directions if d == "BEAR")
            if bear_count >= 3:
                adverse = True
        elif trade.direction == "BEAR" and net_score >= self.REVERSAL_MIN_SCORE:
            bull_count = sum(1 for d in group_directions if d == "BULL")
            if bull_count >= 3:
                adverse = True

        if adverse:
            trade.reversal_tick_count += 1
            logger.info(f"⚠ BUY Reversal tick #{trade.reversal_tick_count}/{self.REVERSAL_CONFIRMATION_TICKS}")
            if trade.reversal_tick_count >= self.REVERSAL_CONFIRMATION_TICKS:
                ltp = await self._get_exit_ltp(trade.instrument_key)
                await self._exit_buy(ltp or trade.peak, "Signal_Reversal")
        else:
            trade.reversal_tick_count = 0

    async def _exit_buy(self, exit_price: float, reason: str):
        async with self._buy_lock:
            trade = self.buy_trade
            if not trade:
                return

            # BUY PnL: profit when price goes UP
            pnl = (exit_price - trade.entry_price) * self.lot_size
            exit_dt = datetime.now(IST)
            held = self._fmt_hold((exit_dt - trade.entry_time).total_seconds())
            logger.info(f"{'✅' if pnl > 0 else '❌'} BUY EXIT: {reason} | "
                         f"{trade.option_type} {trade.strike_price} | "
                         f"{trade.entry_price:.2f}→{exit_price:.2f} | PnL: Rs.{pnl:.2f}")
            logger.info(
                f"{'✅' if pnl > 0 else '❌'} TRADE_CLOSE #{trade.seq} | BUY "
                f"{trade.option_type} {trade.strike_price} | "
                f"{trade.entry_price:.2f}→{exit_price:.2f} | Held:{held} "
                f"| Exit:{reason} | PnL:Rs.{pnl:+.2f}"
            )
            self._record_and_log_day_stats(trade, exit_price, pnl, reason, exit_dt)

            await self.mem.log_buy_trade(
                entry_time=trade.entry_time,
                exit_time=exit_dt,
                direction=trade.direction,
                option_type=trade.option_type,
                strike_price=trade.strike_price,
                instrument_key=trade.instrument_key,
                entry_price=trade.entry_price,
                exit_price=exit_price,
                sl_price=trade.trailing_sl or (trade.entry_price * (1 - self.BUY_HARD_SL_PCT)),
                entry_reason=trade.entry_reason,
                exit_reason=reason,
                pnl=pnl,
                group_scores=trade.group_scores,
                arbitrage_context=trade.arb_context,
            )
            self.buy_trade = None

    # ---- SELL Exit Monitoring ----

    async def _poll_sell_exit(self):
        """Poll every 3s for SELL trade exit.
        TSL + reversal exits ONLY after 1-hour lock.
        Uses WS cache as primary, REST as logged backup.

        Lock-expiry trough reset:
          During the lock, trough tracks the lowest premium seen. If the premium
          dipped then reversed hard, the trough-anchored TSL would be far below the
          current price — meaning the lock masked a large adverse move and the bot
          would exit deep in loss the moment the lock opens.
          Fix: at lock expiry, reset trough to max(trough, entry_price) so the TSL
          is anchored to at most the entry price, not a historical dip. This caps the
          post-lock TSL at entry * (1 + PHASE3_PCT) and prevents runaway losses.
        """
        consecutive_failures = 0
        _lock_expiry_reset_done = False  # one-shot flag per trade

        while self.sell_trade:
            await asyncio.sleep(3.0)
            trade = self.sell_trade
            if not trade:
                break

            ltp = await self._get_exit_ltp(trade.instrument_key)
            if ltp is None or ltp == 0:
                consecutive_failures += 1
                if consecutive_failures >= 20:
                    logger.critical("SELL: 60s price blindness (WS+REST). Force exit.")
                    await self._exit_sell(trade.trough, "Price_Unrecoverable")
                    break
                continue
            consecutive_failures = 0

            entry = trade.entry_price
            time_in_trade = (datetime.now(IST) - trade.entry_time).total_seconds()
            locked = time_in_trade < self.SELL_MIN_HOLD_SECONDS

            # Periodic HOLD mark-to-market log (~every 30s)
            trade.hold_log_count += 1
            if trade.hold_log_count >= 10:
                trade.hold_log_count = 0
                mtm = (entry - ltp) * self.lot_size
                held = self._fmt_hold(time_in_trade)
                tsl_str = f"{trade.trailing_sl:.2f}" if trade.trailing_sl else "-"
                lock_str = "LOCKED" if locked else "OPEN"
                logger.info(
                    f"HOLD #{trade.seq} SELL {trade.option_type} {trade.strike_price} "
                    f"| LTP:{ltp:.2f} | MTM:Rs.{mtm:+.2f} | Trough:{trade.trough:.2f} "
                    f"| Held:{held} | {lock_str} | TSL:{tsl_str}"
                )

            if locked:
                # During 1-hour lock: track trough but only apply catastrophic SL.
                # Theta decay needs time to work — no normal TSL during lock.
                trade.trough = min(trade.trough, ltp)
                catastrophic_sl = entry * (1 + self.SELL_CATASTROPHIC_SL_PCT)
                if ltp >= catastrophic_sl:
                    await self._exit_sell(ltp, f"Catastrophic_SL_Lock @ {ltp:.2f} (>{catastrophic_sl:.2f})")
                    break
                continue

            # ---- Lock just expired — one-shot trough reset ----
            # If the premium rose above entry during the lock (we're in loss territory),
            # reset trough to entry_price so the TSL is anchored from entry, not from
            # a historical dip. This prevents exiting far in loss on lock expiry.
            if not _lock_expiry_reset_done:
                _lock_expiry_reset_done = True
                if trade.trough < entry:
                    # Premium dipped during lock then recovered — reset anchor to entry
                    old_trough = trade.trough
                    trade.trough = entry
                    logger.info(
                        f"⚙ SELL lock expired: trough reset {old_trough:.2f} → {entry:.2f} "
                        f"(current ltp={ltp:.2f}). TSL now anchored from entry."
                    )
                else:
                    logger.info(
                        f"⚙ SELL lock expired: trough={trade.trough:.2f} <= entry={entry:.2f}, "
                        f"no reset needed (in profit). ltp={ltp:.2f}"
                    )

            # Update trough with current ltp (post-lock, normal tracking)
            trade.trough = min(trade.trough, ltp)
            trough = trade.trough
            profit_pct = (entry - trough) / entry  # Positive = profit for seller

            # Phase 5: Hard target — 50% premium decay
            if profit_pct >= self.SELL_PHASE5_TARGET_PCT:
                await self._exit_sell(ltp, f"Target_50% @ {ltp:.2f}")
                break

            # Phase 4: Tight trail (8%) when profit >= 30%
            if profit_pct >= 0.30:
                tsl = round(trough * (1 + self.SELL_PHASE4_TRAIL_PCT), 2)
                if trade.trailing_sl is None or tsl < trade.trailing_sl:
                    trade.trailing_sl = tsl
                if ltp >= trade.trailing_sl:
                    await self._exit_sell(ltp, f"TSL_P4 @ {ltp:.2f} (Trail={trade.trailing_sl:.2f})")
                    break

            # Phase 3: Base trail (12%) - active after lock
            else:
                tsl = round(trough * (1 + self.SELL_PHASE3_TRAIL_PCT), 2)
                if trade.trailing_sl is None or tsl < trade.trailing_sl:
                    trade.trailing_sl = tsl
                if ltp >= trade.trailing_sl:
                    await self._exit_sell(ltp, f"TSL_P3 @ {ltp:.2f} (Trail={trade.trailing_sl:.2f})")
                    break

            # Force exit time
            now_t = datetime.now(IST).strftime("%H:%M:%S")
            if now_t >= self.SELL_FORCE_EXIT_TIME:
                await self._exit_sell(ltp, "Force_Exit_1525")
                break

    async def check_sell_reversal(self, net_score: int, group_directions: list):
        """Called from main loop. Reversal exits only after 1-hour lock."""
        trade = self.sell_trade
        if not trade:
            return

        # Check 1-hour lock
        time_in_trade = (datetime.now(IST) - trade.entry_time).total_seconds()
        if time_in_trade < self.SELL_MIN_HOLD_SECONDS:
            trade.reversal_tick_count = 0
            return

        adverse = False
        # SELL PE = bullish position. Reversal = bearish signal.
        if trade.option_type == "PE" and net_score <= -self.REVERSAL_MIN_SCORE:
            bear_count = sum(1 for d in group_directions if d == "BEAR")
            if bear_count >= 3:
                adverse = True
        # SELL CE = bearish position. Reversal = bullish signal.
        elif trade.option_type == "CE" and net_score >= self.REVERSAL_MIN_SCORE:
            bull_count = sum(1 for d in group_directions if d == "BULL")
            if bull_count >= 3:
                adverse = True

        if adverse:
            trade.reversal_tick_count += 1
            logger.info(f"⚠ SELL Reversal tick #{trade.reversal_tick_count}/{self.REVERSAL_CONFIRMATION_TICKS}")
            if trade.reversal_tick_count >= self.REVERSAL_CONFIRMATION_TICKS:
                ltp = await self._get_exit_ltp(trade.instrument_key)
                await self._exit_sell(ltp or trade.trough, "Signal_Reversal")
        else:
            trade.reversal_tick_count = 0

    async def _exit_sell(self, exit_price: float, reason: str):
        async with self._sell_lock:
            trade = self.sell_trade
            if not trade:
                return

            # SELL PnL: profit when premium FALLS
            pnl = (trade.entry_price - exit_price) * self.lot_size
            exit_dt = datetime.now(IST)
            held = self._fmt_hold((exit_dt - trade.entry_time).total_seconds())
            logger.info(f"{'✅' if pnl > 0 else '❌'} SELL EXIT: {reason} | "
                         f"{trade.option_type} {trade.strike_price} | "
                         f"{trade.entry_price:.2f}→{exit_price:.2f} | PnL: Rs.{pnl:.2f}")
            logger.info(
                f"{'✅' if pnl > 0 else '❌'} TRADE_CLOSE #{trade.seq} | SELL "
                f"{trade.option_type} {trade.strike_price} | "
                f"{trade.entry_price:.2f}→{exit_price:.2f} | Held:{held} "
                f"| Exit:{reason} | PnL:Rs.{pnl:+.2f}"
            )
            self._record_and_log_day_stats(trade, exit_price, pnl, reason, exit_dt)

            await self.mem.log_sell_trade(
                entry_time=trade.entry_time,
                exit_time=exit_dt,
                direction=trade.direction,
                option_type=trade.option_type,
                strike_price=trade.strike_price,
                instrument_key=trade.instrument_key,
                entry_price=trade.entry_price,
                exit_price=exit_price,
                sl_price=trade.trailing_sl or (trade.entry_price * 1.12),
                entry_reason=trade.entry_reason,
                exit_reason=reason,
                pnl=pnl,
                group_scores=trade.group_scores,
                arbitrage_context=trade.arb_context,
            )
            self.sell_trade = None

    # ---- REST LTP Fetch ----

    async def _fetch_ltp(self, instrument_key: str) -> Optional[float]:
        """Fetch option LTP via REST. Only called during active trades as fallback."""
        now_dt = datetime.now(timezone.utc)
        last_call = self._last_rest_call.get(instrument_key)
        
        # Throttle to once every 15 seconds per instrument
        if last_call and (now_dt - last_call).total_seconds() < 15:
            return None

        self._last_rest_call[instrument_key] = now_dt
        
        await self._ensure_session()
        try:
            url = f"https://api.upstox.com/v2/market-quote/ltp?instrument_key={instrument_key}"
            headers = {
                "Accept": "application/json",
                "Authorization": f"Bearer {self.access_token}"
            }
            async with self._http_session.get(url, headers=headers) as resp:
                if resp.status != 200:
                    return None
                body = await resp.json()
                data = body.get("data", {})
                if not data:
                    return None
                item = next(iter(data.values()))
                return float(item["last_price"])
        except Exception as e:
            logger.debug(f"LTP fetch error for {instrument_key}: {e}")
            return None

    async def cleanup(self):
        if self._http_session and not self._http_session.closed:
            await self._http_session.close()
