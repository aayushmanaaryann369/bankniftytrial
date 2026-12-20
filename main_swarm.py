"""
Main Entry Point for Nifty 50 Multi-Segment Swarm Arbitrage Bot
Subscribes to 74 instruments via single Upstox Plus WebSocket (full_d30).
Feeds real-time data to 5 swarm groups (15 agents).
Paper trades options (both BUY and SELL) based on arbitrage detection.
Logs to PostgreSQL with separate tables for buys and sells.
"""

import asyncio
import logging
import os
import platform
import threading
from datetime import datetime, timedelta, timezone, time
from http.server import HTTPServer, BaseHTTPRequestHandler
from dotenv import load_dotenv

from instrument_resolver import InstrumentResolver
from upstox_websocket_engine import SwarmWebSocketEngine
from data_capture import DataCapture
from swarm_group_1_index import IndexTrackerGroup
from swarm_group_2_futures import FuturesAnalyserGroup
from swarm_group_3_options import OptionsAnalyserGroup
from swarm_group_4_stocks import StockTrackerGroup
from swarm_group_5_arbitrage import ArbitrageScannerGroup
from swarm_group_6_stock_orderflow import StockOrderFlowGroup
from trade_decision_engine import TradeDecisionEngine
from paper_trader import PaperTrader
from memory_manager import SwarmMemoryManager

IST = timezone(timedelta(hours=5, minutes=30))

logging.Formatter.converter = lambda *args: datetime.now(IST).timetuple()
logger = logging.getLogger("SWARM.Main")
stock_logger = logging.getLogger("SWARM.Stocks")


# ---- Health Server (HuggingFace) ----

class _HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header('Content-Type', 'text/plain')
        self.end_headers()
        self.wfile.write(b'BANKNIFTY_SWARM_ACTIVE')
    def log_message(self, fmt, *args):
        pass


def start_health_server(port=7860):
    """
    Starts a background HTTP server for HuggingFace health checks.
    Binds to 0.0.0.0:7860 to ensure 'Running' status.
    """
    if platform.system() == "Windows":
        try:
            import subprocess
            # Kill anything holding port 7860 to avoid 'Address already in use'
            kill_cmd = f'for /f "tokens=5" %a in (\'netstat -aon ^| findstr :{port}\') do taskkill /F /PID %a'
            subprocess.run(kill_cmd, shell=True, capture_output=True)
        except:
            pass

    class _HFHandler(_HealthHandler):
        def do_GET(self):
            # Print a heartbeat to the HF console on every check
            print(f"[{datetime.now(IST)}] \u2713 HuggingFace Health Check Received on port {port}")
            super().do_GET()

    server = HTTPServer(('0.0.0.0', port), _HFHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    logger.info(f"✓ Health server ACTIVE on port {port} [Thread: {thread.name}]")
    return server


# ---- Main Controller ----

class SwarmController:
    EVAL_INTERVAL = 3.0  # seconds (reduced from 5s for better responsiveness)

    def __init__(self):
        load_dotenv()
        self.access_token = os.environ.get("UPSTOX_ACCESS_TOKEN", "").strip()

        # Core modules
        self.resolver = InstrumentResolver()
        self.ws_engine = SwarmWebSocketEngine(self.access_token)
        self.data_capture = DataCapture(self.resolver)
        self.mem = SwarmMemoryManager()

        # Swarm groups
        self.g1 = IndexTrackerGroup()
        self.g2 = FuturesAnalyserGroup()
        self.g3 = OptionsAnalyserGroup()
        self.g4 = StockTrackerGroup()
        self.g5 = ArbitrageScannerGroup()
        self.g6 = StockOrderFlowGroup()

        # Trade modules
        self.decision_engine = TradeDecisionEngine()
        self.paper_trader = None  # Initialized after resolver

        # Stale LTP watchdog state
        self._last_index_ltp = None
        self._stale_tick_count = 0
        self._STALE_THRESHOLD = 3   # 3 consecutive identical ticks (~9s) → reconnect
        self._boot_diag_done = False
        self._off_hours_count = 0   # throttle the "market closed" log line
        self._last_offhours_log = None  # timestamp of last off-hours heartbeat
        self._loop_start = None         # first eval-loop tick time (boot grace)

        # ---- Day tracking (for enriched logs + EOD summary) ----
        self._day_high = 0.0
        self._day_low = 0.0
        self._day_close = 0.0
        self._eod_triggered = False
        self._market_was_live = False   # True once a live in-hours tick is processed

    async def boot_sequence(self) -> bool:
        """Sequential initialization."""
        logger.info("=" * 60)
        logger.info("BANKNIFTY SWARM ARBITRAGE BOT — BOOT SEQUENCE")
        logger.info("=" * 60)

        # 1. Database
        logger.info("Boot 1/5: PostgreSQL...")
        if not await self.mem.initialize():
            logger.error("Boot 1 FAILED: Database connection failed.")
            return False

        # 2. Instruments
        logger.info("Boot 2/5: Instrument Resolution...")
        if not await self.resolver.initialize():
            logger.error("Boot 2 FAILED: Instrument resolution failed.")
            return False

        # 3. Fibonacci historical data
        logger.info("Boot 3/5: Fibonacci PDH/PDL...")
        await self.g1.fetch_historical(self.resolver.index_key, self.access_token)

        # 4. Wait for 09:15 AM
        logger.info("Boot 4/6: Checking Market Open (09:15 IST)...")
        wait_count = 0
        while True:
            now_ist = datetime.now(IST).time()
            if now_ist >= time(9, 15):
                break
            if wait_count % 60 == 0:
                logger.info(f"Waiting for 09:15:00 IST... Current time: {now_ist.strftime('%H:%M:%S')}")
            wait_count += 1
            await asyncio.sleep(1.0)

        # 5. Fetch Initial Index LTP via REST
        logger.info("Boot 5/6: Fetching Initial Index LTP via REST...")
        index_ltp = await self.resolver.fetch_index_rest(self.access_token)
        if index_ltp == 0:
            logger.warning("REST LTP failed. Using CSV fallback.")
            index_ltp = self.resolver.index_last_price
        
        if index_ltp == 0:
            logger.error("Boot FAILED: No index LTP available.")
            return False

        logger.info(f"Index Reference Price: {index_ltp}")

        # 6. Prepare WebSocket Connection & Subscription
        logger.info("Boot 6/6: Preparing WebSocket Subscription Keys...")
        all_keys = self.resolver.get_all_subscription_keys(index_ltp)
        
        full_keys = [k for k in all_keys if k.startswith("NSE_EQ")] # Max 50 stocks
        full_d30_keys = [k for k in all_keys if not k.startswith("NSE_EQ")] # Options, Futures, Index
        
        self.ws_engine._subscriptions = {
            "full_d30": full_d30_keys,
            "full": full_keys
        }
        logger.info(f"✓ Target subscription size: {len(full_d30_keys)} full_d30, {len(full_keys)} full")

        # Initialize paper trader
        logger.info("Initializing Paper Trader...")
        self.paper_trader = PaperTrader(
            self.access_token, self.resolver, self.resolver.lot_size,
            self.ws_engine.state_cache, self.ws_engine
        )

        logger.info("=" * 60)
        logger.info("BOOT COMPLETE — STARTING SWARM SERVICES")
        logger.info("=" * 60)
        return True

    async def evaluation_loop(self):
        """Main swarm evaluation loop — every 3 seconds."""
        logger.info("Evaluation loop active.")
        while True:
            await asyncio.sleep(self.EVAL_INTERVAL)

            now_ist = datetime.now(IST).time()
            if self._loop_start is None:
                self._loop_start = datetime.now(IST)

            # Market hours: 09:15 - 15:25 IST
            if now_ist < time(9, 15) or now_ist > time(15, 30):
                # EOD forced exits
                if now_ist >= time(15, 25):
                    if self.paper_trader.has_active_sell:
                        logger.warning("EOD: Force exit SELL")
                        await self.paper_trader.check_sell_reversal(999, ["BULL"]*5)
                if now_ist >= time(15, 20):
                    if self.paper_trader.has_active_buy:
                        logger.warning("EOD: Force exit BUY")
                        await self.paper_trader.check_buy_reversal(999, ["BEAR"]*5)

                # EOD summary box — fire once at/after 15:30 IST, only if we traded live today
                if now_ist >= time(15, 30) and self._market_was_live and not self._eod_triggered:
                    self._eod_triggered = True
                    self.paper_trader.log_eod_summary(
                        index_close=self._day_close or self._last_index_ltp or 0.0,
                        day_high=self._day_high,
                        day_low=self._day_low,
                    )

                # Off-hours heartbeat — every 5 min. Always fires regardless of
                # WS feed state (off-hours the live feed is empty). An 8s boot
                # grace lets the one-time boot logs print first.
                _now = datetime.now(IST)
                if (_now - self._loop_start).total_seconds() >= 8:
                    if (self._last_offhours_log is None or
                            (_now - self._last_offhours_log).total_seconds() >= 300):
                        self._last_offhours_log = _now
                        reason = ("Trading session complete for the day"
                                  if self._eod_triggered else
                                  "Pre-market / outside trading hours")
                        logger.info(f"Market closed ({reason}). Next open 09:15 IST.")
                self._off_hours_count += 1
                continue

            # Snapshot all data
            snapshot = self.data_capture.snapshot(self.ws_engine.state_cache)

            index_data = snapshot["index"]
            futures_data = snapshot["futures"]
            options_data = snapshot["options"]
            stocks_data = snapshot["stocks"]

            # ---- Data Integrity Gate ----
            target_size = sum(len(keys) for keys in getattr(self.ws_engine, '_subscriptions', {}).values())
            cache_size = len(self.ws_engine.state_cache)
            if self.ws_engine.is_connected and target_size > 0:
                if cache_size < target_size - 5:
                    logger.warning(f"Data integrity warning: Cache has {cache_size}/{target_size} instruments. Waiting for stream...")
                    
                    self._stale_tick_count += 1
                    if self._stale_tick_count > 2:
                        logger.error("Data stream incomplete. Forcing WS reconnect...")
                        self.ws_engine.is_connected = False
                        self._stale_tick_count = 0
                    continue

            index_ltp = index_data.get("ltp", 0)
            if index_ltp == 0:
                continue

            # ---- Track intraday high / low / last (for EOD summary) ----
            self._day_high = max(self._day_high, index_ltp) if self._day_high else index_ltp
            self._day_low = min(self._day_low, index_ltp) if self._day_low else index_ltp
            self._day_close = index_ltp
            self._market_was_live = True

            # ---- Stale LTP watchdog ----
            if index_ltp == self._last_index_ltp:
                self._stale_tick_count += 1
                if self._stale_tick_count >= self._STALE_THRESHOLD:
                    logger.warning(
                        f"⚠️ INDEX LTP FROZEN at {index_ltp} for {self._stale_tick_count} consecutive ticks "
                        f"(~{self._stale_tick_count * self.EVAL_INTERVAL:.0f}s) — reconnecting WebSocket NOW"
                    )
                    self.ws_engine.is_connected = False
                    self._stale_tick_count = 0
                    self._last_index_ltp = None
                    self._boot_diag_done = False
                    continue
            else:
                if self._stale_tick_count > 0:
                    logger.info(f"✓ LTP unfrozen after {self._stale_tick_count} ticks (was {self._last_index_ltp} → now {index_ltp})")
                self._stale_tick_count = 0
                self._last_index_ltp = index_ltp

            # ---- Boot diagnostic (once per session / once per reconnect) ----
            if not self._boot_diag_done:
                self.data_capture.run_boot_diagnostic(self.ws_engine.state_cache)
                self._boot_diag_done = True


            # Run all 5 swarm groups inside a protective block
            try:
                gv1 = self.g1.analyze(index_data)
                gv2 = self.g2.analyze(futures_data, index_ltp, options_data, self.resolver.atm_strike)
                gv3 = self.g3.analyze(options_data, self.resolver.atm_strike)
                gv4 = self.g4.analyze(stocks_data, index_data.get("velocity_60s", 0))
                gv5 = self.g5.analyze(futures_data, index_data, stocks_data,
                                       index_ltp, gv1, gv2, gv3, gv4)
                gv6 = self.g6.analyze(stocks_data)

                # Log scores
                net = (gv1.combined_score + gv2.combined_score + gv3.combined_score +
                       gv4.combined_score + gv5.combined_score + gv6.combined_score)

                # ---- Enriched context: futures premium + ATM CE/PE premiums ----
                fut_ltp = futures_data[0].get("ltp", 0.0) if futures_data else 0.0
                fut_prem = futures_data[0].get("premium_to_spot", 0.0) if futures_data else 0.0
                atm = int(self.resolver.atm_strike) if self.resolver.atm_strike else 0
                atm_pkt = options_data.get(atm, {})
                ce_ltp = atm_pkt.get("CE", {}).get("ltp", 0.0)
                pe_ltp = atm_pkt.get("PE", {}).get("ltp", 0.0)

                logger.info(
                    f"IDX:{index_ltp:.1f} FUT:{fut_ltp:.1f}({fut_prem:+.1f}) | "
                    f"ATM:{atm} CE:{ce_ltp:.2f} PE:{pe_ltp:.2f} | "
                    f"G1:{gv1.combined_score:+d} G2:{gv2.combined_score:+d} "
                    f"G3:{gv3.combined_score:+d} G4:{gv4.combined_score:+d} G5:{gv5.combined_score:+d} "
                    f"G6:{gv6.combined_score:+d} | Net:{net:+d}"
                )

                # ---- Stock basket snapshot every ~60s (12 BankNifty banks) ----
                if self.data_capture.tick_count % 20 == 0 and stocks_data:
                    rows = []
                    advancers = 0
                    decliners = 0
                    for sym, sd in stocks_data.items():
                        chg = sd.get("change_pct", 0.0)
                        if chg > 0:
                            advancers += 1
                        elif chg < 0:
                            decliners += 1
                        rows.append(f"{sym}:{sd.get('ltp', 0.0):.1f}({chg:+.2f}%)")
                    stock_logger.info(
                        f"BREADTH: Adv:{advancers} Dec:{decliners} of {len(stocks_data)} | "
                        + " ".join(rows)
                    )

                # Check reversals for active positions
                group_dirs = [gv1.direction, gv2.direction, gv3.direction,
                              gv4.direction, gv5.direction, gv6.direction]

                if self.paper_trader.has_active_buy:
                    await self.paper_trader.check_buy_reversal(net, group_dirs)

                if self.paper_trader.has_active_sell:
                    await self.paper_trader.check_sell_reversal(net, group_dirs)

                # Trade decision (only if slots available)
                if not self.paper_trader.has_active_buy or not self.paper_trader.has_active_sell:
                    verdict = self.decision_engine.evaluate(
                        gv1, gv2, gv3, gv4, gv5, gv6,
                        self.paper_trader.has_active_buy,
                        self.paper_trader.has_active_sell,
                    )

                    if verdict.action != "NO_TRADE":
                        success = await self.paper_trader.enter_trade(
                            verdict, index_ltp, self.ws_engine.state_cache
                        )
                        if success:
                            self.decision_engine.confirm_entry()
            except Exception as e:
                import traceback
                logger.error(f"Critical error during swarm evaluation: {e}")
                logger.debug(traceback.format_exc())
                # The loop continues to the next tick safely

            # Log snapshot to DB (every 20th tick = ~60s at 3s)
            if self.data_capture.tick_count % 20 == 0:
                await self.mem.log_swarm_snapshot(
                    gv1.combined_score, gv2.combined_score, gv3.combined_score,
                    gv4.combined_score, gv5.combined_score, net,
                    f"BUY:{self.paper_trader.has_active_buy} SELL:{self.paper_trader.has_active_sell}",
                    f"G5_arb={getattr(gv5, 'arb_detail', '')}"
                )

    async def run_forever(self):
        if not await self.boot_sequence():
            logger.error("Boot failed. Exiting.")
            return

        await asyncio.gather(
            self.ws_engine.listen(),
            self.evaluation_loop(),
            self._housekeeping(),
        )

    async def _housekeeping(self):
        while True:
            await asyncio.sleep(600)
            await self.mem.cleanup_old_snapshots()


async def main():
    bot = SwarmController()
    try:
        await bot.run_forever()
    finally:
        if bot.ws_engine:
            await bot.ws_engine.close()
        if bot.paper_trader:
            await bot.paper_trader.cleanup()


if __name__ == "__main__":
    start_health_server(7860)

    if platform.system() == "Windows":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s"
    )
    logging.getLogger("websockets").setLevel(logging.WARNING)

    try:
        logger.info("Starting BankNifty Swarm Arbitrage Bot...")
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Bot stopped manually.")
    except Exception as e:
        logger.critical(f"FATAL CRASH: {e}", exc_info=True)
