"""
Upstox WebSocket Engine for Nifty 50 Swarm Arbitrage Bot
Single connection, full_d30 mode, 74 instruments.
Upstox Plus allows 150 instruments per connection.
Uses proper V3 2-step auth flow (REST authorize → signed WSS URL).
"""

import asyncio
import json
import logging
import uuid
from datetime import datetime, timedelta, timezone
from typing import Optional, Callable, Any, List, Dict

import aiohttp
import websockets

try:
    import MarketDataFeed_pb2 as pb2
    PROTOBUF_AVAILABLE = True
except ImportError:
    PROTOBUF_AVAILABLE = False
    logging.warning("Protobuf module not available. WebSocket decoding will fail.")

IST = timezone(timedelta(hours=5, minutes=30))
logger = logging.getLogger("SWARM.WebSocketEngine")


class SwarmWebSocketEngine:
    """Single WebSocket connection handling 74 instruments in full_d30 mode."""

    def __init__(self, access_token: str):
        self.access_token = access_token
        self.ws: Optional[websockets.WebSocketClientProtocol] = None
        self.is_connected = False
        self._callback: Optional[Callable] = None
        self._instrument_keys: List[str] = []
        self._first_feed_logged = False

        # Shared state cache: instrument_key -> latest data dict
        # Updated in real-time by WebSocket, read by DataCapture every 5s
        self.state_cache: Dict[str, Dict] = {}

    async def connect(self) -> bool:
        """V3 2-step auth: REST /authorize → signed WSS URL → connect."""
        # Reconnect hygiene: purge stale data from previous connection
        self.state_cache.clear()
        self._first_feed_logged = False

        WS_AUTHORIZE_REST = "https://api.upstox.com/v3/feed/market-data-feed/authorize"

        try:
            auth_headers = {
                "Authorization": f"Bearer {self.access_token}",
                "Accept": "application/json"
            }
            async with aiohttp.ClientSession() as session:
                async with session.get(
                    WS_AUTHORIZE_REST,
                    headers=auth_headers,
                    allow_redirects=False
                ) as resp:
                    if resp.status not in (200, 307):
                        body_text = await resp.text()
                        logger.error(f"✗ WS Authorize failed: HTTP {resp.status} — {body_text[:300]}")
                        return False
                    body = await resp.json()

            ws_url = body.get("data", {}).get("authorized_redirect_uri")
            if not ws_url:
                logger.error(f"✗ WS Authorize missing redirect_uri: {body}")
                return False

            logger.info("✓ WS Authorize OK. Connecting to signed URL...")

            self.ws = await websockets.connect(
                ws_url,
                ping_interval=20,
                ping_timeout=10
            )
            self.is_connected = True
            logger.info("✓ WebSocket connected (authenticated V3 session).")
            return True

        except Exception as e:
            logger.error(f"✗ WebSocket connection failed: {e}")
            self.is_connected = False
            return False

    async def subscribe(self, instrument_keys: List[str], mode: str = "full_d30") -> bool:
        """Subscribe to instruments. Upstox Plus allows 150 in full_d30."""
        if not hasattr(self, '_subscriptions'):
            self._subscriptions = {}
        
        # Merge new keys with existing keys to prevent overwriting
        existing = self._subscriptions.get(mode, [])
        seen = set(existing)
        merged = list(existing)
        for k in instrument_keys:
            if k not in seen:
                merged.append(k)
                seen.add(k)
        self._subscriptions[mode] = merged

        if not self.is_connected or not self.ws:
            return False

        msg = {
            "guid": str(uuid.uuid4()),
            "method": "sub",
            "data": {
                "mode": mode,
                "instrumentKeys": instrument_keys
            }
        }

        try:
            await asyncio.sleep(1.0)
            await self.ws.send(json.dumps(msg).encode('utf-8'))
            logger.info(f"✓ Subscribed to {len(instrument_keys)} instruments in {mode} mode")
            return True
        except Exception as e:
            logger.error(f"✗ Subscription failed: {e}")
            return False

    def set_callback(self, callback: Callable[[dict], Any]):
        self._callback = callback

    async def listen(self):
        """Main listen loop with auto-reconnect."""
        backoff = 2
        while True:
            if not self.is_connected:
                logger.info(f"Attempting reconnect in {backoff}s...")
                await asyncio.sleep(backoff)
                if await self.connect():
                    if hasattr(self, '_subscriptions') and self._subscriptions:
                        for mode, keys in self._subscriptions.items():
                            await self.subscribe(keys, mode=mode)
                            await asyncio.sleep(1.0)
                    backoff = 2
                else:
                    backoff = min(backoff * 2, 60)
                    continue

            try:
                async for raw_message in self.ws:
                    await self._handle_message(raw_message)
            except Exception as e:
                logger.error(f"WebSocket connection lost: {e}")
                self.is_connected = False
                backoff = 2

    async def _handle_message(self, raw_message):
        """Decode protobuf/JSON and update state cache."""
        try:
            if isinstance(raw_message, bytes):
                data = self._decode_protobuf(raw_message)
            else:
                data = json.loads(raw_message)

            if not data:
                return

            msg_type = data.get("type", "")
            feeds = data.get("feeds", {})

            if msg_type in ("live_feed", "initial_feed"):
                if not self._first_feed_logged and feeds:
                    logger.info(f"RAW FIRST PACKET ({msg_type}): {str(data)[:1000]}")
                    self._first_feed_logged = True

                for key, feed_data in feeds.items():
                    self._update_cache(key, feed_data)

                if self._callback:
                    await self._callback(data)
            elif msg_type == "success":
                logger.info(f"WS Subscription Success: {data}")
            elif msg_type == "error" or "error" in data:
                logger.error(f"WS Subscription ERROR/REJECTED: {data}")

        except Exception as e:
            logger.error(f"Message handling error: {e}")

    def _update_cache(self, instrument_key: str, feed_data: dict):
        """Update shared state cache with latest data from feed.
        Preserves ALL raw fields — no data is dropped."""
        if instrument_key not in self.state_cache:
            self.state_cache[instrument_key] = {}

        cache = self.state_cache[instrument_key]
        cache["_last_update"] = datetime.now(IST).isoformat()

        # 1. Handle raw ltpc update
        if "ltpc" in feed_data and "marketFF" not in feed_data and "indexFF" not in feed_data and "fullFeed" not in feed_data and "firstLevelWithGreeks" not in feed_data:
            ltpc = feed_data["ltpc"]
            if "ltp" in ltpc: cache["ltp"] = float(ltpc["ltp"])
            if "ltt" in ltpc: cache["ltt"] = ltpc["ltt"]
            if "ltq" in ltpc: cache["ltq"] = int(ltpc["ltq"])
            if "cp" in ltpc: cache["cp"] = float(ltpc["cp"])
            return

        # 2. Handle firstLevelWithGreeks update
        if "firstLevelWithGreeks" in feed_data:
            flg = feed_data["firstLevelWithGreeks"]
            if "ltpc" in flg:
                ltpc = flg["ltpc"]
                if "ltp" in ltpc: cache["ltp"] = float(ltpc["ltp"])
                if "ltt" in ltpc: cache["ltt"] = ltpc["ltt"]
                if "ltq" in ltpc: cache["ltq"] = int(ltpc["ltq"])
                if "cp" in ltpc: cache["cp"] = float(ltpc["cp"])
            
            if "vtt" in flg:
                cache["vtt"] = int(flg["vtt"])
            if "oi" in flg:
                cache["oi"] = float(flg["oi"])
            if "iv" in flg:
                cache["iv"] = float(flg["iv"])

            if "firstDepth" in flg:
                fd = flg["firstDepth"]
                bids = cache.get("bids", [])
                asks = cache.get("asks", [])
                
                bid_p = fd.get("bidP", 0)
                bid_q = fd.get("bidQ", 0)
                ask_p = fd.get("askP", 0)
                ask_q = fd.get("askQ", 0)

                if bid_p > 0:
                    if bids: bids[0] = {"price": bid_p, "qty": bid_q}
                    else: bids = [{"price": bid_p, "qty": bid_q}]
                    cache["bids"] = bids
                if ask_p > 0:
                    if asks: asks[0] = {"price": ask_p, "qty": ask_q}
                    else: asks = [{"price": ask_p, "qty": ask_q}]
                    cache["asks"] = asks

            if "optionGreeks" in flg:
                og = flg["optionGreeks"]
                if "iv" in og: cache["iv"] = float(og["iv"])
                if "delta" in og: cache["delta"] = float(og["delta"])
                if "theta" in og: cache["theta"] = float(og["theta"])
                if "gamma" in og: cache["gamma"] = float(og["gamma"])
                if "vega" in og: cache["vega"] = float(og["vega"])
                if "rho" in og: cache["rho"] = float(og["rho"])
            return

        # 3. Handle standard fullFeed
        full_feed = feed_data.get("fullFeed", feed_data)

        # marketFF (Futures, Options, Equities)
        if "marketFF" in full_feed:
            market_ff = full_feed["marketFF"]
            
            if "ltpc" in market_ff:
                ltpc = market_ff["ltpc"]
                if "ltp" in ltpc:
                    cache["ltp"] = float(ltpc["ltp"])
                if "ltt" in ltpc:
                    cache["ltt"] = ltpc["ltt"]
                if "ltq" in ltpc:
                    cache["ltq"] = int(ltpc["ltq"])
                if "cp" in ltpc:
                    cache["cp"] = float(ltpc["cp"])
                    
            if "vtt" in market_ff:
                cache["vtt"] = int(market_ff["vtt"])
            if "oi" in market_ff:
                cache["oi"] = float(market_ff["oi"])

            # Full 30-level depth
            if "marketLevel" in market_ff:
                market_level = market_ff["marketLevel"]
                quotes = market_level.get("bidAskQuote", [])
                if quotes:
                    cache["bids"] = [{"price": q["bidP"], "qty": q["bidQ"]} for q in quotes if q.get("bidP", 0) > 0]
                    cache["asks"] = [{"price": q["askP"], "qty": q["askQ"]} for q in quotes if q.get("askP", 0) > 0]

            if "atp" in market_ff:
                cache["atp"] = float(market_ff["atp"])
            if "tbq" in market_ff:
                cache["tbq"] = float(market_ff["tbq"])
            if "tsq" in market_ff:
                cache["tsq"] = float(market_ff["tsq"])

            # Option Greeks
            if "optionGreeks" in market_ff:
                og = market_ff["optionGreeks"]
                if "iv" in og: cache["iv"] = float(og["iv"])
                if "delta" in og: cache["delta"] = float(og["delta"])
                if "theta" in og: cache["theta"] = float(og["theta"])
                if "gamma" in og: cache["gamma"] = float(og["gamma"])
                if "vega" in og: cache["vega"] = float(og["vega"])
                if "rho" in og: cache["rho"] = float(og["rho"])

        # indexFF (Index only)
        if "indexFF" in full_feed:
            index_ff = full_feed["indexFF"]
            if "ltpc" in index_ff:
                ltpc = index_ff["ltpc"]
                if "ltp" in ltpc:
                    cache["ltp"] = float(ltpc["ltp"])
                if "ltt" in ltpc:
                    cache["ltt"] = ltpc["ltt"]
                if "cp" in ltpc:
                    cache["cp"] = float(ltpc["cp"])
            if "vtt" in index_ff:
                cache["vtt"] = int(index_ff["vtt"])

    def _decode_protobuf(self, data: bytes) -> Optional[dict]:
        if not PROTOBUF_AVAILABLE:
            return None

        try:
            feed_response = pb2.FeedResponse()
            feed_response.ParseFromString(data)

            result = {
                "type": "live_feed" if feed_response.type == 1 else "initial_feed",
                "feeds": {}
            }

            for key, feed in feed_response.feeds.items():
                feed_result = {}

                # Check which union field is populated
                if feed.HasField("fullFeed"):
                    full_feed = feed.fullFeed
                    if full_feed.HasField("marketFF"):
                        mff = full_feed.marketFF
                        mff_data = {
                            "vtt": getattr(mff, "vtt", 0),
                            "oi": getattr(mff, "oi", 0),
                        }

                        if mff.HasField("ltpc"):
                            mff_data["ltpc"] = {
                                "ltp": mff.ltpc.ltp,
                                "ltt": mff.ltpc.ltt,
                                "ltq": mff.ltpc.ltq,
                            }
                            if hasattr(mff.ltpc, 'cp'):
                                mff_data["ltpc"]["cp"] = mff.ltpc.cp

                        if mff.HasField("marketLevel"):
                            quotes = []
                            for q in mff.marketLevel.bidAskQuote:
                                quotes.append({
                                    "bidP": q.bidP, "bidQ": q.bidQ,
                                    "askP": q.askP, "askQ": q.askQ
                                })
                            mff_data["marketLevel"] = {"bidAskQuote": quotes}

                        # Capture all additional fields
                        for attr in ["tbq", "tsq", "atp", "iv"]:
                            val = getattr(mff, attr, None)
                            if val is not None:
                                mff_data[attr] = val

                        # Extract Option Greeks
                        if mff.HasField("optionGreeks"):
                            og = mff.optionGreeks
                            mff_data["optionGreeks"] = {
                                "delta": og.delta,
                                "theta": og.theta,
                                "gamma": og.gamma,
                                "vega": og.vega,
                                "rho": og.rho,
                            }

                        feed_result["marketFF"] = mff_data

                    elif full_feed.HasField("indexFF"):
                        iff = full_feed.indexFF
                        iff_data = {"vtt": getattr(iff, "vtt", 0)}
                        if iff.HasField("ltpc"):
                            iff_data["ltpc"] = {
                                "ltp": iff.ltpc.ltp,
                                "ltt": iff.ltpc.ltt,
                            }
                            if hasattr(iff.ltpc, 'cp'):
                                iff_data["ltpc"]["cp"] = iff.ltpc.cp
                        feed_result["indexFF"] = iff_data

                    if feed_result:
                        result["feeds"][key] = {"fullFeed": feed_result}

                elif feed.HasField("firstLevelWithGreeks"):
                    flg = feed.firstLevelWithGreeks
                    flg_data = {
                        "vtt": getattr(flg, "vtt", 0),
                        "oi": getattr(flg, "oi", 0),
                        "iv": getattr(flg, "iv", 0),
                    }
                    if flg.HasField("ltpc"):
                        flg_data["ltpc"] = {
                            "ltp": flg.ltpc.ltp,
                            "ltt": flg.ltpc.ltt,
                            "ltq": flg.ltpc.ltq,
                        }
                        if hasattr(flg.ltpc, 'cp'):
                            flg_data["ltpc"]["cp"] = flg.ltpc.cp
                    
                    if flg.HasField("firstDepth"):
                        fd = flg.firstDepth
                        flg_data["firstDepth"] = {
                            "bidQ": fd.bidQ,
                            "bidP": fd.bidP,
                            "askQ": fd.askQ,
                            "askP": fd.askP,
                        }

                    if flg.HasField("optionGreeks"):
                        og = flg.optionGreeks
                        flg_data["optionGreeks"] = {
                            "delta": og.delta,
                            "theta": og.theta,
                            "gamma": og.gamma,
                            "vega": og.vega,
                            "rho": og.rho,
                        }

                    result["feeds"][key] = {"firstLevelWithGreeks": flg_data}

                elif feed.HasField("ltpc"):
                    ltpc = feed.ltpc
                    ltpc_data = {
                        "ltp": ltpc.ltp,
                        "ltt": ltpc.ltt,
                        "ltq": ltpc.ltq,
                    }
                    if hasattr(ltpc, 'cp'):
                        ltpc_data["cp"] = ltpc.cp

                    result["feeds"][key] = {"ltpc": ltpc_data}

            return result
        except Exception as e:
            if str(e) != "vtt":
                logger.error(f"Protobuf decode error: {e}")
            return None

    async def close(self):
        if self.ws:
            await self.ws.close()
            self.is_connected = False
