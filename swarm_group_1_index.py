"""
Swarm Group 1: Index Tracker
3 Agents: Price Momentum, Fibonacci Level, Volatility Regime
Tracks Nifty 50 Index movements for directional bias.
Each agent scores -10 to +10.
"""

import logging
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional
from urllib.parse import quote

import aiohttp

IST = timezone(timedelta(hours=5, minutes=30))
logger = logging.getLogger("SWARM.G1_Index")


@dataclass
class AgentScore:
    agent: str
    score: int
    direction: str
    reason: str


@dataclass
class GroupVerdict:
    group: str
    combined_score: int
    direction: str
    agents: List[AgentScore]


# ---- Agent 1: Price Momentum ----

class PriceMomentumAgent:
    """Tracks index velocity across multiple timeframes.
    Detects sustained moves, acceleration, and exhaustion."""

    def analyze(self, index_data: Dict) -> AgentScore:
        score = 0
        reasons = []

        v5 = index_data.get("velocity_5s", 0)
        v30 = index_data.get("velocity_30s", 0)
        v60 = index_data.get("velocity_60s", 0)
        v180 = index_data.get("velocity_180s", 0)
        prices = index_data.get("prices", [])

        if len(prices) < 21:  # 60s warmup at 3s intervals
            return AgentScore("PriceMomentum", 0, "NONE", "Warmup")

        # Sustained move: all timeframes agree (BankNifty-scaled ~2.3x)
        all_up = v30 > 25 and v60 > 45 and v180 > 90
        all_down = v30 < -25 and v60 < -45 and v180 < -90

        if all_up:
            score += 4
            reasons.append(f"Sustained_UP({v30:+.0f},{v60:+.0f},{v180:+.0f})")
        elif all_down:
            score -= 4
            reasons.append(f"Sustained_DOWN({v30:+.0f},{v60:+.0f},{v180:+.0f})")

        # Acceleration: 30s velocity vs expected from 60s
        if len(prices) >= 21:
            expected_30s = v60 / 2
            accel = v30 - expected_30s
            if accel > 35:
                # Actual 30s is MORE BULLISH than 60s trend predicts
                # (e.g., downtrend decelerating or uptrend accelerating)
                score += 3
                reasons.append(f"Bull_Accel({accel:+.0f})")
            elif accel < -35:
                # Actual 30s is MORE BEARISH than 60s trend predicts
                # (e.g., uptrend decelerating or downtrend accelerating)
                score -= 3
                reasons.append(f"Bear_Accel({accel:+.0f})")

        # Pure speed
        if abs(v60) > 185:
            score += 2 if v60 > 0 else -2
            reasons.append(f"Fast({v60:+.0f}/60s)")
        elif abs(v60) > 115:
            score += 1 if v60 > 0 else -1

        # Exhaustion: 30s opposing 180s
        if v180 > 140 and v30 < -12:
            score -= 1
            reasons.append("Fading_Up")
        elif v180 < -140 and v30 > 12:
            score += 1
            reasons.append("Fading_Down")

        score = max(-10, min(10, score))
        direction = "BULL" if score > 0 else ("BEAR" if score < 0 else "NONE")
        return AgentScore("PriceMomentum", score, direction,
                          ", ".join(reasons) if reasons else "Neutral")


# ---- Agent 2: Fibonacci Level ----

class FibonacciLevelAgent:
    """Maps PDH/PDL grid and scores proximity to support/resistance nodes.
    Adapted from nifty_brain_1_fibo.py."""

    def __init__(self):
        self.pdh = 0.0
        self.pdl = 0.0
        self.fibo_levels = []
        self.has_data = False
        self.ratios = [
            -4.236, -2.618, -1.618, -1.272, -0.786, -0.618, -0.382, -0.236,
            0.0, 0.236, 0.382, 0.618, 0.786, 1.0, 1.272, 1.618, 2.618, 4.236
        ]

    async def fetch_pdh_pdl(self, index_key: str, access_token: str) -> bool:
        """Fetch previous day high/low from Upstox REST API."""
        try:
            today = datetime.now(IST).date()
            to_date = today - timedelta(days=1)
            from_date = today - timedelta(days=7)

            encoded_key = quote(index_key, safe='')
            url = (f"https://api.upstox.com/v2/historical-candle/{encoded_key}/day/"
                   f"{to_date.strftime('%Y-%m-%d')}/{from_date.strftime('%Y-%m-%d')}")

            headers = {
                "Authorization": f"Bearer {access_token}",
                "Accept": "application/json"
            }

            async with aiohttp.ClientSession() as session:
                async with session.get(url, headers=headers) as response:
                    if response.status != 200:
                        logger.error(f"PDH/PDL fetch error: HTTP {response.status}")
                        return False
                    data = await response.json()

            if data.get("status") != "success":
                return False

            candles = data.get("data", {}).get("candles", [])
            if not candles:
                return False

            last = candles[0]
            self.pdh = float(last[2])
            self.pdl = float(last[3])

            range_size = self.pdh - self.pdl
            self.fibo_levels = sorted([
                round(self.pdl + (range_size * r), 2) for r in self.ratios
            ])
            self.has_data = True

            logger.info(f"✓ Fibonacci grid: PDH={self.pdh}, PDL={self.pdl} ({range_size:.1f}pts)")
            return True
        except Exception as e:
            logger.error(f"Fibonacci fetch error: {e}")
            return False

    def analyze(self, index_data: Dict) -> AgentScore:
        ltp = index_data.get("ltp", 0.0)
        if not self.has_data or ltp == 0.0:
            return AgentScore("FibonacciLevel", 0, "NONE", "No data")

        closest = min(self.fibo_levels, key=lambda x: abs(x - ltp))
        dist = abs(ltp - closest)

        score = 0
        if dist <= 35:
            score = 5 if ltp > closest else -5
        elif dist <= 70:
            score = 3 if ltp > closest else -3
        elif dist <= 115:
            score = 1 if ltp > closest else -1

        side = "support" if ltp > closest else "resistance"
        direction = "BULL" if score > 0 else ("BEAR" if score < 0 else "NONE")
        return AgentScore("FibonacciLevel", score, direction,
                          f"Dist {dist:.0f}pts from {closest:.0f} [{side}]")


# ---- Agent 3: Volatility Regime ----

class VolatilityRegimeAgent:
    """Monitors 5-min range % and rate-of-change.
    Contracting = pre-breakout, Expanding = trending."""

    def __init__(self):
        self.range_history = deque(maxlen=60)  # 5 min of range % values

    def analyze(self, index_data: Dict) -> AgentScore:
        range_pct = index_data.get("range_5m_pct", 0)
        self.range_history.append(range_pct)

        score = 0
        reasons = []

        if len(self.range_history) < 10:  # 30s warmup at 3s
            return AgentScore("VolatilityRegime", 0, "NONE", "Warmup")

        # Current range regime
        if range_pct > 0.5:
            reasons.append(f"Expanding({range_pct:.2f}%)")
            # In expanding regime, momentum is reliable
            v60 = index_data.get("velocity_60s", 0)
            if v60 > 70:
                score += 3
            elif v60 < -70:
                score -= 3
        elif range_pct < 0.15:
            reasons.append(f"Contracting({range_pct:.2f}%)")
            # Dead market, suppress signals
            score = 0

        # Range rate-of-change: is volatility increasing?
        recent = list(self.range_history)
        if len(recent) >= 20:  # 60s at 3s
            old_avg = sum(recent[-20:-10]) / 10
            new_avg = sum(recent[-10:]) / 10
            if old_avg > 0:
                vol_roc = (new_avg - old_avg) / old_avg * 100
                if vol_roc > 50:
                    # Volatility expanding rapidly — breakout imminent
                    v30 = index_data.get("velocity_30s", 0)
                    if v30 > 0:
                        score += 2
                        reasons.append(f"Vol_Expanding({vol_roc:.0f}%)")
                    elif v30 < 0:
                        score -= 2
                        reasons.append(f"Vol_Expanding({vol_roc:.0f}%)")

        score = max(-10, min(10, score))
        direction = "BULL" if score > 0 else ("BEAR" if score < 0 else "NONE")
        return AgentScore("VolatilityRegime", score, direction,
                          ", ".join(reasons) if reasons else "Neutral regime")


# ---- Group 1 Orchestrator ----

class IndexTrackerGroup:
    """Orchestrates 3 index tracking agents."""

    def __init__(self):
        self.momentum = PriceMomentumAgent()
        self.fibonacci = FibonacciLevelAgent()
        self.volatility = VolatilityRegimeAgent()

    async def fetch_historical(self, index_key: str, access_token: str):
        await self.fibonacci.fetch_pdh_pdl(index_key, access_token)

    def analyze(self, index_data: Dict) -> GroupVerdict:
        a1 = self.momentum.analyze(index_data)
        a2 = self.fibonacci.analyze(index_data)
        a3 = self.volatility.analyze(index_data)

        combined = a1.score + a2.score + a3.score
        combined = max(-30, min(30, combined))

        direction = "BULL" if combined > 0 else ("BEAR" if combined < 0 else "NONE")

        return GroupVerdict(
            group="G1_Index",
            combined_score=combined,
            direction=direction,
            agents=[a1, a2, a3]
        )
