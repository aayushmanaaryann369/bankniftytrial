"""
Data Capture Engine for Nifty 50 Swarm Arbitrage Bot
Every 3 seconds, snapshots all 74 instruments from the shared state cache
and routes structured data packets to swarm groups.
Maintains rolling deques for rate-of-change calculations.
Zero data fields are wasted — every raw field is assigned to agents.
"""

import logging
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional

IST = timezone(timedelta(hours=5, minutes=30))
logger = logging.getLogger("SWARM.DataCapture")


@dataclass
class TickHistory:
    """Rolling price/volume history for a single instrument."""
    ltp: deque = field(default_factory=lambda: deque(maxlen=600))       # 30 min at 3s
    volume: deque = field(default_factory=lambda: deque(maxlen=600))
    oi: deque = field(default_factory=lambda: deque(maxlen=600))
    bid_qty_total: deque = field(default_factory=lambda: deque(maxlen=600))
    ask_qty_total: deque = field(default_factory=lambda: deque(maxlen=600))


class DataCapture:
    """Snapshots WebSocket state cache and builds structured packets for swarm groups."""

    def __init__(self, instrument_resolver):
        self.resolver = instrument_resolver
        self.tick_count = 0

        # Rolling history per instrument
        self.histories: Dict[str, TickHistory] = {}

        # Index-level history
        self.index_history = TickHistory()

        # Stock change tracking (for breadth)
        # open price = first WS tick received AFTER 09:15 IST (not OHLC API, not pre-market)
        self.stock_open_prices: Dict[str, float] = {}
        self.index_open_price: float = 0.0  # first market-hours index tick
        self._boot_diagnostic_done = False

    def run_boot_diagnostic(self, state_cache: Dict[str, Dict]):
        """Run once after first subscription tick. Logs ONLY instruments with
        missing or zero fields so we can quickly see what data isn't arriving.
        Normal instruments (all fields present) are not logged to avoid noise."""
        if self._boot_diagnostic_done:
            return
        self._boot_diagnostic_done = True

        logger.info("===== BOOT DIAGNOSTIC: Checking all instrument data =====")
        problems_found = 0

        # Check index
        idx_key = self.resolver.index_key
        idx_data = state_cache.get(idx_key, {})
        idx_issues = []
        if not idx_data:
            idx_issues.append("NO DATA IN CACHE")
        elif float(idx_data.get("ltp", 0)) == 0:
            idx_issues.append("ltp=0")
        if idx_issues:
            logger.warning(f"  DIAGNOSTIC | INDEX ({idx_key}) | Issues: {', '.join(idx_issues)}")
            problems_found += 1

        # Check futures
        for fut in self.resolver.future_keys:
            key = fut["key"]
            sym = fut["trading_symbol"]
            data = state_cache.get(key, {})
            issues = []
            if not data:
                issues.append("NO DATA IN CACHE")
            else:
                if float(data.get("ltp", 0)) == 0: issues.append("ltp=0")
                if float(data.get("oi", 0)) == 0: issues.append("oi=0")
                if not data.get("bids"): issues.append("bids missing")
                if not data.get("asks"): issues.append("asks missing")
            if issues:
                logger.warning(f"  DIAGNOSTIC | FUTURES {sym} ({key}) | Issues: {', '.join(issues)}")
                problems_found += 1

        # Check options (sample: ATM and 2 wings)
        subscribed = self.resolver.get_subscribed_strikes()
        if not subscribed:
            logger.warning("  DIAGNOSTIC | No option strikes subscribed — ATM may not be resolved yet")
            problems_found += 1
        opt_zeros, opt_missing = 0, 0
        for strike in subscribed:
            for opt_type in ["CE", "PE"]:
                key = self.resolver.get_option_key(strike, opt_type)
                if not key:
                    continue
                data = state_cache.get(key, {})
                issues = []
                if not data:
                    issues.append("NO DATA IN CACHE")
                    opt_missing += 1
                else:
                    if float(data.get("ltp", 0)) == 0:
                        issues.append("ltp=0")
                        opt_zeros += 1
                    if not data.get("bids"): issues.append("bids missing")
                    if not data.get("asks"): issues.append("asks missing")
                if issues:
                    logger.warning(f"  DIAGNOSTIC | OPTION {strike}{opt_type} ({key}) | Issues: {', '.join(issues)}")
                    problems_found += 1

        # Check stocks (only log per-stock if issue; summarise totals)
        stock_issues_list = []
        stocks_ok = 0
        for symbol, key in list(self.resolver.stock_keys.items()):
            data = state_cache.get(key, {})
            issues = []
            if not data:
                issues.append("NO DATA")
            elif float(data.get("ltp", 0)) == 0:
                issues.append("ltp=0")
            if issues:
                stock_issues_list.append(f"{symbol}({', '.join(issues)})")
            else:
                stocks_ok += 1

        if stock_issues_list:
            logger.warning(f"  DIAGNOSTIC | STOCKS with issues ({len(stock_issues_list)}/{stocks_ok + len(stock_issues_list)}): "
                           f"{', '.join(stock_issues_list[:10])}" +
                           (f"... +{len(stock_issues_list)-10} more" if len(stock_issues_list) > 10 else ""))
            problems_found += len(stock_issues_list)
        else:
            logger.info(f"  DIAGNOSTIC | STOCKS: all {stocks_ok} OK")

        if problems_found == 0:
            logger.info("===== BOOT DIAGNOSTIC: All instruments healthy =====")
        else:
            logger.warning(f"===== BOOT DIAGNOSTIC COMPLETE: {problems_found} issues found =====")

    def snapshot(self, state_cache: Dict[str, Dict]) -> Dict:
        """Take a full snapshot and return structured data for all 5 groups.
        Called every 3 seconds by the main loop."""
        self.tick_count += 1
        now = datetime.now(IST)

        # Build group-specific data packets
        index_data = self._build_index_data(state_cache)
        futures_data = self._build_futures_data(state_cache)
        options_data = self._build_options_data(state_cache)
        stocks_data = self._build_stocks_data(state_cache)

        return {
            "tick": self.tick_count,
            "time": now.strftime("%H:%M:%S"),
            "timestamp": now,
            "index": index_data,
            "futures": futures_data,
            "options": options_data,
            "stocks": stocks_data,
        }

    def _ensure_history(self, key: str) -> TickHistory:
        if key not in self.histories:
            self.histories[key] = TickHistory()
        return self.histories[key]

    def _build_index_data(self, cache: Dict) -> Dict:
        """Build index packet for Group 1."""
        key = self.resolver.index_key
        data = cache.get(key, {})
        ltp = float(data.get("ltp", 0.0))

        self.index_history.ltp.append(ltp)
        h = self.index_history

        # Track index open price (first tick after 09:15 IST)
        now_ist = datetime.now(IST)
        market_open = now_ist.replace(hour=9, minute=15, second=0, microsecond=0)
        if self.index_open_price == 0.0 and ltp > 0 and now_ist >= market_open:
            self.index_open_price = ltp

        # Velocity calculations (calibrated for 3-second eval interval)
        velocity_5s = 0.0
        velocity_30s = 0.0
        velocity_60s = 0.0
        velocity_180s = 0.0

        prices = list(h.ltp)
        if len(prices) >= 2:
            velocity_5s = prices[-1] - prices[-2]        # 1 tick = 3s
        if len(prices) >= 10:    # 30s / 3s = 10 ticks
            velocity_30s = prices[-1] - prices[-10]
        if len(prices) >= 20:    # 60s / 3s = 20 ticks
            velocity_60s = prices[-1] - prices[-20]
        if len(prices) >= 60:    # 180s / 3s = 60 ticks
            velocity_180s = prices[-1] - prices[-60]

        # 5-min range (100 ticks at 3s)
        window = prices[-100:] if len(prices) >= 100 else prices
        range_high = max(window) if window else 0
        range_low = min(window) if window else 0
        mid = (range_high + range_low) / 2 if (range_high + range_low) > 0 else 1
        range_pct = (range_high - range_low) / mid * 100

        return {
            "ltp": ltp,
            "open_price": self.index_open_price,
            "velocity_5s": velocity_5s,
            "velocity_30s": velocity_30s,
            "velocity_60s": velocity_60s,
            "velocity_180s": velocity_180s,
            "range_5m_high": range_high,
            "range_5m_low": range_low,
            "range_5m_pct": range_pct,
            "prices": prices,
        }

    def _build_futures_data(self, cache: Dict) -> List[Dict]:
        """Build futures packet for Group 2. One dict per future contract."""
        index_ltp = float(cache.get(self.resolver.index_key, {}).get("ltp", 0.0))
        result = []

        for i, fut in enumerate(self.resolver.future_keys):
            key = fut["key"]
            data = cache.get(key, {})
            ltp = float(data.get("ltp", 0.0))

            hist = self._ensure_history(key)
            hist.ltp.append(ltp)
            hist.volume.append(int(data.get("vtt", 0)))
            hist.oi.append(float(data.get("oi", 0.0)))

            bids = data.get("bids", [])
            asks = data.get("asks", [])
            total_bid = sum(b.get("qty", 0) for b in bids)
            total_ask = sum(a.get("qty", 0) for a in asks)
            hist.bid_qty_total.append(total_bid)
            hist.ask_qty_total.append(total_ask)

            # Premium to spot
            premium = ltp - index_ltp if index_ltp > 0 else 0

            # Spread (best ask - best bid)
            spread = 0.0
            if bids and asks:
                spread = float(asks[0].get("price", 0)) - float(bids[0].get("price", 0))

            # Bid-ask ratio
            ba_ratio = total_bid / total_ask if total_ask > 0 else 1.0

            result.append({
                "key": key,
                "expiry": str(fut["expiry"]),
                "symbol": fut["trading_symbol"],
                "ltp": ltp,
                "premium_to_spot": premium,
                "vtt": int(data.get("vtt", 0)),
                "oi": float(data.get("oi", 0.0)),
                "ltq": int(data.get("ltq", 0)),
                "tbq": float(data.get("tbq", 0.0)),
                "tsq": float(data.get("tsq", 0.0)),
                "bids": bids,
                "asks": asks,
                "total_bid_qty": total_bid,
                "total_ask_qty": total_ask,
                "bid_ask_ratio": ba_ratio,
                "spread": spread,
                "ltp_history": list(hist.ltp),
                "oi_history": list(hist.oi),
                "volume_history": list(hist.volume),
                "bid_history": list(hist.bid_qty_total),
                "ask_history": list(hist.ask_qty_total),
            })

        return result

    def _build_options_data(self, cache: Dict) -> Dict:
        """Build options packet for Group 3. Keyed by strike."""
        result = {}
        subscribed_strikes = self.resolver.get_subscribed_strikes()

        for strike in subscribed_strikes:
            strike_data = {}
            for opt_type in ["CE", "PE"]:
                key = self.resolver.get_option_key(strike, opt_type)
                if not key:
                    continue
                data = cache.get(key, {})
                ltp = float(data.get("ltp", 0.0))

                hist = self._ensure_history(key)
                hist.ltp.append(ltp)
                hist.oi.append(float(data.get("oi", 0.0)))
                hist.volume.append(int(data.get("vtt", 0)))

                bids = data.get("bids", [])
                asks = data.get("asks", [])

                spread = 0.0
                if bids and asks:
                    spread = float(asks[0].get("price", 0)) - float(bids[0].get("price", 0))

                strike_data[opt_type] = {
                    "key": key,
                    "ltp": ltp,
                    "oi": float(data.get("oi", 0.0)),
                    "vtt": int(data.get("vtt", 0)),
                    "ltq": int(data.get("ltq", 0)),
                    "iv": float(data.get("iv", 0.0)),
                    "delta": float(data.get("delta", 0.0)),
                    "theta": float(data.get("theta", 0.0)),
                    "gamma": float(data.get("gamma", 0.0)),
                    "vega": float(data.get("vega", 0.0)),
                    "spread": spread,
                    "bids": bids,
                    "asks": asks,
                    "ltp_history": list(hist.ltp),
                    "oi_history": list(hist.oi),
                }

            if strike_data:
                result[int(strike)] = strike_data  # force int key for fail-safety

        return result

    def _build_stocks_data(self, cache: Dict) -> Dict:
        """Build stocks packet for Group 4. Keyed by symbol.
        Open price = first WS tick received AFTER 09:15 IST.
        Ticks before 09:15 are last-day data and must be rejected."""
        result = {}
        now_ist = datetime.now(IST)
        market_open = now_ist.replace(hour=9, minute=15, second=0, microsecond=0)

        for symbol, key in self.resolver.stock_keys.items():
            data = cache.get(key, {})
            ltp = float(data.get("ltp", 0.0))

            if ltp == 0.0:
                continue

            # Only lock in open price after 09:15 IST to avoid last-day stale ticks
            if symbol not in self.stock_open_prices and ltp > 0 and now_ist >= market_open:
                self.stock_open_prices[symbol] = ltp

            # NOTE: Until the 2nd WS tick after 09:15 for each stock, change_pct will be 0.
            # This is acceptable because the 09:20 blackout prevents entries during this warmup.
            # By 09:20, all 50 stocks will have had ~100 ticks of real data.
            open_px = self.stock_open_prices.get(symbol, ltp)
            change_pct = ((ltp - open_px) / open_px * 100) if open_px > 0 else 0.0

            hist = self._ensure_history(key)
            hist.ltp.append(ltp)

            bids = data.get("bids", [])
            asks = data.get("asks", [])
            total_bid = sum(b.get("qty", 0) for b in bids)
            total_ask = sum(a.get("qty", 0) for a in asks)

            result[symbol] = {
                "key": key,
                "ltp": ltp,
                "change_pct": change_pct,
                "vtt": int(data.get("vtt", 0)),
                "total_bid_qty": total_bid,
                "total_ask_qty": total_ask,
                "ltp_history": list(hist.ltp),
            }

        return result
