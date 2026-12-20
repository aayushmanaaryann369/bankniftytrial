"""
PostgreSQL Memory Manager for Nifty 50 Swarm Arbitrage Bot
Separate tables for option BUY trades and SELL trades.
Swarm snapshot table for post-market analysis.
All timestamps strictly IST-enforced.
"""

import os
import logging
import json
from datetime import datetime, timedelta, timezone
import asyncpg

IST = timezone(timedelta(hours=5, minutes=30))

logger = logging.getLogger("SWARM.MemoryManager")


class SwarmMemoryManager:
    _instance = None

    def __new__(cls):
        if cls._instance is None:
            cls._instance = super(SwarmMemoryManager, cls).__new__(cls)
            cls._instance.pool = None
        return cls._instance

    async def initialize(self):
        if self.pool is not None:
            return True

        db_url = os.environ.get("DATABASE_URL")
        if not db_url:
            logger.error("No DATABASE_URL found. Memory module disabled.")
            return False

        try:
            self.pool = await asyncpg.create_pool(db_url, min_size=1, max_size=5)
            await self._create_tables()
            logger.info("✓ Connected to PostgreSQL memory store (IST Enforced).")
            return True
        except Exception as e:
            logger.error(f"Failed to connect to PostgreSQL: {e}")
            return False

    async def _create_tables(self):
        async with self.pool.acquire() as conn:
            # Option BUY trades table
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS swarm_banknifty_option_buys (
                    id SERIAL PRIMARY KEY,
                    entry_time TIMESTAMPTZ NOT NULL,
                    exit_time TIMESTAMPTZ,
                    direction VARCHAR(10),
                    option_type VARCHAR(5),
                    strike_price REAL,
                    instrument_key VARCHAR(100),
                    entry_price REAL,
                    exit_price REAL,
                    sl_price REAL,
                    entry_reason TEXT,
                    exit_reason TEXT,
                    pnl REAL,
                    group_scores TEXT,
                    arbitrage_context TEXT
                );
            """)

            # Option SELL trades table
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS swarm_banknifty_option_sells (
                    id SERIAL PRIMARY KEY,
                    entry_time TIMESTAMPTZ NOT NULL,
                    exit_time TIMESTAMPTZ,
                    direction VARCHAR(10),
                    option_type VARCHAR(5),
                    strike_price REAL,
                    instrument_key VARCHAR(100),
                    entry_price REAL,
                    exit_price REAL,
                    sl_price REAL,
                    entry_reason TEXT,
                    exit_reason TEXT,
                    pnl REAL,
                    group_scores TEXT,
                    arbitrage_context TEXT
                );
            """)

            # Swarm snapshot diagnostics table
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS swarm_banknifty_snapshots (
                    id SERIAL PRIMARY KEY,
                    ts TIMESTAMPTZ DEFAULT NOW(),
                    group1_score INT,
                    group2_score INT,
                    group3_score INT,
                    group4_score INT,
                    group5_score INT,
                    net_score INT,
                    verdict VARCHAR(20),
                    detail TEXT
                );
                CREATE INDEX IF NOT EXISTS idx_swarm_banknifty_snap_ts ON swarm_banknifty_snapshots(ts);
            """)

    def _force_ist_digits(self, dt):
        """Normalises any datetime to a proper IST-aware instant before storage.
        Naive datetimes are assumed to already be IST. Aware datetimes are
        converted to IST. The stored TIMESTAMPTZ then represents the true instant,
        so CSV/DB exports show correct IST wall-clock time."""
        if dt is None:
            return None
        if dt.tzinfo is None:
            return dt.replace(tzinfo=IST)
        return dt.astimezone(IST)

    async def log_buy_trade(self, entry_time, exit_time, direction, option_type,
                            strike_price, instrument_key, entry_price, exit_price,
                            sl_price, entry_reason, exit_reason, pnl,
                            group_scores=None, arbitrage_context=None):
        if self.pool is None:
            return
        try:
            entry_time = self._force_ist_digits(entry_time)
            exit_time = self._force_ist_digits(exit_time)
            gs = json.dumps(group_scores) if group_scores else None
            async with self.pool.acquire() as conn:
                await conn.execute("""
                    INSERT INTO swarm_banknifty_option_buys
                    (entry_time, exit_time, direction, option_type, strike_price,
                     instrument_key, entry_price, exit_price, sl_price,
                     entry_reason, exit_reason, pnl, group_scores, arbitrage_context)
                    VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
                """, entry_time, exit_time, direction, option_type,
                     float(strike_price), instrument_key, float(entry_price),
                     float(exit_price), float(sl_price), entry_reason,
                     exit_reason, float(pnl), gs, arbitrage_context)
            logger.info("✓ BUY trade logged to PostgreSQL.")
        except Exception as e:
            logger.error(f"Log BUY trade error: {e}")

    async def log_sell_trade(self, entry_time, exit_time, direction, option_type,
                             strike_price, instrument_key, entry_price, exit_price,
                             sl_price, entry_reason, exit_reason, pnl,
                             group_scores=None, arbitrage_context=None):
        if self.pool is None:
            return
        try:
            entry_time = self._force_ist_digits(entry_time)
            exit_time = self._force_ist_digits(exit_time)
            gs = json.dumps(group_scores) if group_scores else None
            async with self.pool.acquire() as conn:
                await conn.execute("""
                    INSERT INTO swarm_banknifty_option_sells
                    (entry_time, exit_time, direction, option_type, strike_price,
                     instrument_key, entry_price, exit_price, sl_price,
                     entry_reason, exit_reason, pnl, group_scores, arbitrage_context)
                    VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
                """, entry_time, exit_time, direction, option_type,
                     float(strike_price), instrument_key, float(entry_price),
                     float(exit_price), float(sl_price), entry_reason,
                     exit_reason, float(pnl), gs, arbitrage_context)
            logger.info("✓ SELL trade logged to PostgreSQL.")
        except Exception as e:
            logger.error(f"Log SELL trade error: {e}")

    async def log_swarm_snapshot(self, g1, g2, g3, g4, g5, net, verdict, detail=""):
        if self.pool is None:
            return
        try:
            now_ist = datetime.now(IST)
            async with self.pool.acquire() as conn:
                await conn.execute("""
                    INSERT INTO swarm_banknifty_snapshots
                    (ts, group1_score, group2_score, group3_score,
                     group4_score, group5_score, net_score, verdict, detail)
                    VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
                """, now_ist, g1, g2, g3, g4, g5, net, verdict, detail[:500])
        except Exception as e:
            logger.debug(f"Snapshot log error: {e}")

    async def cleanup_old_snapshots(self):
        """Keep only last 2 hours of snapshot data."""
        if self.pool is None:
            return
        cutoff = datetime.now(IST) - timedelta(hours=2)
        try:
            async with self.pool.acquire() as conn:
                await conn.execute(
                    "DELETE FROM swarm_banknifty_snapshots WHERE ts < $1", cutoff
                )
        except Exception:
            pass
