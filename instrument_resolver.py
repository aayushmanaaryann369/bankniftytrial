"""
Instrument Resolver for Nifty 50 Swarm Arbitrage Bot
Resolves all 74 instrument keys at boot:
  - 50 Nifty 50 constituent stocks (NSE_EQ)
  - 1 Nifty 50 Index (NSE_INDEX)
  - 3 Nifty Futures nearest expiries (NSE_FO)
  - 10 Option strikes ATM±5 × CE+PE = 20 instruments (NSE_FO)
All resolved from Upstox master CSV. No synthetic data.
"""

import gzip
import io
import os
import logging
import aiohttp
from datetime import datetime, date, time, timedelta, timezone
from typing import Optional, List, Dict, Tuple

IST = timezone(timedelta(hours=5, minutes=30))
logger = logging.getLogger("SWARM.InstrumentResolver")

# Nifty 50 constituent stock symbols (May 2026)
NIFTY_50_SYMBOLS = [
    "HDFCBANK", "ICICIBANK", "SBIN", "AXISBANK", "KOTAKBANK",
    "INDUSINDBK", "BANKBARODA", "PNB", "CANBK", "FEDERALBNK",
    "IDFCFIRSTB", "AUBANK",
]

# Sector mapping for Group 4 agents (BankNifty sub-groups)
SECTOR_MAP = {
    "PRIVATE_LARGE": ["HDFCBANK", "ICICIBANK", "AXISBANK", "KOTAKBANK"],
    "PRIVATE_MID": ["INDUSINDBK", "FEDERALBNK", "IDFCFIRSTB", "AUBANK"],
    "PSU": ["SBIN", "BANKBARODA", "PNB", "CANBK"],
}

# Approximate BankNifty free-float weights (normalized to ~1.0)
# Used by Group 5 divergence agent for weighted basket comparison
WEIGHT_MAP = {
    "HDFCBANK": 0.28, "ICICIBANK": 0.24, "SBIN": 0.09, "AXISBANK": 0.08,
    "KOTAKBANK": 0.08, "INDUSINDBK": 0.04, "FEDERALBNK": 0.03, "BANKBARODA": 0.03,
    "PNB": 0.025, "CANBK": 0.025, "IDFCFIRSTB": 0.02, "AUBANK": 0.015,
}


class InstrumentResolver:
    MASTER_URL_CSV = "https://assets.upstox.com/market-quote/instruments/exchange/NSE.csv.gz"

    def __init__(self):
        self.index_key = "NSE_INDEX|Nifty Bank"
        self.stock_keys: Dict[str, str] = {}      # symbol -> NSE_EQ|token
        self.future_keys: List[Dict] = []          # [{key, expiry, trading_symbol}] sorted by expiry
        self.option_keys: Dict[int, Dict[str, str]] = {}  # strike -> {CE: key, PE: key}
        self.options_expiry: Optional[date] = None
        self.lot_size: int = 35
        self.atm_strike: int = 0
        self.subscribed_strikes = set()            # Dynamically tracked set of subscribed strikes
        self.all_instruments: List[Dict] = []
        self.index_last_price: float = 0.0

    async def initialize(self, index_ltp: float = 0.0) -> bool:
        """Full resolution of all 74 instruments."""
        try:
            logger.info("Step 1/5: Downloading Upstox master instrument data...")
            instruments = await self._download_master()
            if not instruments:
                logger.error("Step 1 FAILED: Empty instruments list.")
                return False
            self.all_instruments = instruments

            logger.info("Step 2/5: Resolving 12 BankNifty stocks...")
            self._resolve_stocks(instruments)
            logger.info(f"  → Resolved {len(self.stock_keys)}/12 stocks")

            logger.info("Step 3/5: Resolving 3 Nifty Futures...")
            self._resolve_futures(instruments)
            logger.info(f"  → Resolved {len(self.future_keys)} futures")

            logger.info("Step 4/5: Resolving Options expiry...")
            self.options_expiry = self._get_nearest_options_expiry(instruments)
            if not self.options_expiry:
                logger.error("Step 4 FAILED: No valid options expiry found.")
                return False
            logger.info(f"  → Options expiry: {self.options_expiry}")

            logger.info("Step 5/5: Building options strike map...")
            self._build_options_map(instruments, self.options_expiry)
            logger.info(f"  → {len(self.option_keys)} strikes mapped")

            self._log_summary()
            return True
        except Exception as e:
            logger.error(f"Instrument resolution error: {e}", exc_info=True)
            return False

    def resolve_atm_options(self, index_ltp: float) -> List[str]:
        """Given current index LTP, resolve ATM±5 option keys (20 instruments).
        Returns list of instrument keys to subscribe."""
        self.atm_strike = round(index_ltp / 100) * 100
        strikes_needed = [self.atm_strike + (i * 100) for i in range(-5, 6)]  # ATM-5 to ATM+5 = 11 strikes
        self.subscribed_strikes = set(strikes_needed)

        keys = []
        for strike in strikes_needed:
            if strike in self.option_keys:
                ce_key = self.option_keys[strike].get("CE")
                pe_key = self.option_keys[strike].get("PE")
                if ce_key:
                    keys.append(ce_key)
                if pe_key:
                    keys.append(pe_key)

        logger.info(f"ATM={self.atm_strike} | Resolved {len(keys)} option instruments for {len(strikes_needed)} strikes")
        return keys

    def get_option_key(self, strike: int, opt_type: str) -> Optional[str]:
        return self.option_keys.get(strike, {}).get(opt_type)

    def get_all_subscription_keys(self, index_ltp: float) -> List[str]:
        """Returns all keys to subscribe on WebSocket."""
        keys = [self.index_key]
        keys.extend(self.stock_keys.values())
        keys.extend([f["key"] for f in self.future_keys])
        keys.extend(self.resolve_atm_options(index_ltp))
        return keys

    async def fetch_index_rest(self, access_token: str) -> float:
        """Fetch Nifty 50 Index LTP via REST API."""
        url = f"https://api.upstox.com/v2/market-quote/ltp?instrument_key={self.index_key}"
        headers = {
            "Accept": "application/json",
            "Authorization": f"Bearer {access_token}"
        }
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=5)) as session:
                async with session.get(url, headers=headers) as resp:
                    if resp.status == 200:
                        body = await resp.json()
                        data = body.get("data", {})
                        if data:
                            item = next(iter(data.values()))
                            return float(item.get("last_price", 0.0))
        except Exception as e:
            logger.error(f"Failed to fetch initial Index LTP via REST: {e}")
        return 0.0

    def get_near_future_key(self) -> Optional[str]:
        return self.future_keys[0]["key"] if self.future_keys else None

    def get_subscribed_strikes(self) -> List[int]:
        """Return the strikes currently subscribed around ATM."""
        return list(self.subscribed_strikes)

    # ---- Private Methods ----

    async def _download_master(self) -> List[Dict]:
        import pandas as pd
        today_str = datetime.now(IST).strftime('%Y-%m-%d')
        cache_file = f"upstox_nse_{today_str}.csv.gz"

        try:
            if os.path.exists(cache_file):
                logger.info(f"Using local CSV cache: {cache_file}")
                with open(cache_file, 'rb') as f:
                    content = f.read()
            else:
                logger.info(f"Downloading NSE master CSV (no cache for {today_str})...")
                timeout = aiohttp.ClientTimeout(total=90)
                async with aiohttp.ClientSession(timeout=timeout) as session:
                    async with session.get(self.MASTER_URL_CSV) as resp:
                        if resp.status != 200:
                            logger.error(f"CSV download failed: HTTP {resp.status}")
                            return []
                        content = await resp.read()
                        with open(cache_file, 'wb') as f:
                            f.write(content)
                        logger.info(f"CSV saved: {cache_file} ({len(content)/1024:.1f} KB)")

            df = pd.read_csv(io.BytesIO(content), compression='gzip', low_memory=False)
            logger.info(f"CSV parsed: {len(df)} instruments loaded.")
            return df.to_dict('records')
        except Exception as e:
            logger.error(f"Master CSV error: {e}", exc_info=True)
            return []

    def _resolve_stocks(self, instruments: List[Dict]):
        """Resolve NSE_EQ instrument keys for all 50 Nifty stocks."""
        for instr in instruments:
            key = str(instr.get("instrument_key", ""))
            symbol = str(instr.get("tradingsymbol", ""))
            name = str(instr.get("name", ""))
            i_type = str(instr.get("instrument_type", ""))

            # Capture Index last price
            if key == self.index_key:
                self.index_last_price = float(instr.get("last_price", 0))

            if not key.startswith("NSE_EQ|"):
                continue

            # Special mapping for TATAMOTORS (renamed to TMCV in recent Upstox feeds)
            if symbol == "TMCV":
                symbol = "TATAMOTORS"

            # Match by tradingsymbol (exact match for EQ segment)
            if i_type in ["EQ", "EQUITY"] and symbol in NIFTY_50_SYMBOLS:
                self.stock_keys[symbol] = key
            elif name in NIFTY_50_SYMBOLS and i_type in ["EQ", "EQUITY", ""]:
                if name not in self.stock_keys:
                    self.stock_keys[name] = key

    def _resolve_futures(self, instruments: List[Dict]):
        """Resolve nearest 3 BANKNIFTY futures."""
        today_date = datetime.now(IST).date()
        candidates = []

        for instr in instruments:
            i_type = str(instr.get("instrument_type", ""))
            name = str(instr.get("name", ""))
            key = str(instr.get("instrument_key", ""))

            if name != "BANKNIFTY" or i_type not in ["FUT", "FUTIDX"] or not key.startswith("NSE_FO|"):
                continue

            expiry_raw = instr.get("expiry")
            if not expiry_raw:
                continue

            try:
                if isinstance(expiry_raw, (int, float)):
                    exp_date = datetime.fromtimestamp(int(expiry_raw)/1000, tz=IST).date()
                else:
                    exp_date = datetime.strptime(str(expiry_raw)[:10], '%Y-%m-%d').date()

                if exp_date >= today_date:
                    candidates.append({
                        "key": key,
                        "expiry": exp_date,
                        "trading_symbol": str(instr.get("tradingsymbol", ""))
                    })
            except Exception:
                continue

        candidates.sort(key=lambda x: x["expiry"])
        self.future_keys = candidates[:3]

    def _get_nearest_options_expiry(self, instruments: List[Dict]) -> Optional[date]:
        """Find nearest valid NIFTY options expiry."""
        now_ist = datetime.now(IST)
        today = now_ist.date()
        cutoff_passed = now_ist.time() >= time(15, 30)

        valid_dates = set()
        for instr in instruments:
            i_type = str(instr.get("instrument_type", ""))
            o_type = str(instr.get("option_type", ""))
            name = str(instr.get("name", ""))

            opt_type = None
            if i_type in ["CE", "PE"]:
                opt_type = i_type
            elif i_type == "OPTIDX" and o_type in ["CE", "PE"]:
                opt_type = o_type

            if name == "BANKNIFTY" and opt_type:
                expiry_raw = instr.get("expiry")
                if not expiry_raw:
                    continue
                try:
                    if isinstance(expiry_raw, (int, float)):
                        exp_dt = datetime.fromtimestamp(int(expiry_raw)/1000, tz=IST).date()
                    else:
                        exp_dt = datetime.strptime(str(expiry_raw)[:10], '%Y-%m-%d').date()
                    valid_dates.add(exp_dt)
                except Exception:
                    pass

        for exp in sorted(valid_dates):
            if exp == today and not cutoff_passed:
                return exp
            if exp > today:
                return exp
        return None

    def _build_options_map(self, instruments: List[Dict], target_expiry: date):
        """Build strike -> {CE: key, PE: key} map for target expiry."""
        for instr in instruments:
            i_type = str(instr.get("instrument_type", ""))
            o_type = str(instr.get("option_type", ""))
            name = str(instr.get("name", ""))
            key = str(instr.get("instrument_key", ""))

            opt_type = None
            if i_type in ["CE", "PE"]:
                opt_type = i_type
            elif i_type == "OPTIDX" and o_type in ["CE", "PE"]:
                opt_type = o_type

            if name != "BANKNIFTY" or not opt_type or not key.startswith("NSE_FO|"):
                continue

            expiry_raw = instr.get("expiry")
            if not expiry_raw:
                continue
            try:
                if isinstance(expiry_raw, (int, float)):
                    exp_date = datetime.fromtimestamp(int(expiry_raw)/1000, tz=IST).date()
                else:
                    exp_date = datetime.strptime(str(expiry_raw)[:10], '%Y-%m-%d').date()
            except Exception:
                continue

            if exp_date != target_expiry:
                continue

            strike_raw = instr.get("strike_price") or instr.get("strike")
            if strike_raw is None or str(strike_raw).lower() == 'nan':
                continue

            try:
                strike = int(float(strike_raw))
            except (ValueError, TypeError):
                continue

            if strike == 0:
                continue

            if strike not in self.option_keys:
                self.option_keys[strike] = {}
            self.option_keys[strike][opt_type] = key

    def _log_summary(self):
        logger.info("=" * 60)
        logger.info("INSTRUMENT RESOLUTION SUMMARY")
        logger.info(f"  Index:   {self.index_key}")
        logger.info(f"  Stocks:  {len(self.stock_keys)}/12 resolved")
        missing = [s for s in NIFTY_50_SYMBOLS if s not in self.stock_keys]
        if missing:
            logger.warning(f"  Missing: {missing}")
        for f in self.future_keys:
            logger.info(f"  Future:  {f['trading_symbol']} ({f['key']}) exp={f['expiry']}")
        logger.info(f"  Options: {len(self.option_keys)} strikes for expiry {self.options_expiry}")
        logger.info(f"  Lot:     {self.lot_size}")
        logger.info("=" * 60)
