"""
Swarm Group 4: Stock Tracker
2 Agents: Sector Momentum, Market Breadth
Tracks all 50 Nifty constituent stocks for divergence detection.
Each agent scores -10 to +10.
"""

import logging
from collections import deque
from dataclasses import dataclass
from typing import Dict, List

from instrument_resolver import SECTOR_MAP, WEIGHT_MAP

logger = logging.getLogger("SWARM.G4_Stocks")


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


# ---- Agent 1: Sector Momentum ----

class SectorMomentumAgent:
    """Groups 50 stocks into sectors, tracks sector-level momentum.
    Detects rotation patterns and leadership shifts."""

    def __init__(self):
        self.sector_momentum_history: Dict[str, deque] = {
            sector: deque(maxlen=60) for sector in SECTOR_MAP
        }

    def analyze(self, stocks_data: Dict) -> AgentScore:
        if len(stocks_data) < 8:
            return AgentScore("SectorMomentum", 0, "NONE", "Insufficient stocks")

        score = 0
        reasons = []

        # Calculate sector-level change %
        sector_changes = {}
        for sector, symbols in SECTOR_MAP.items():
            changes = []
            for sym in symbols:
                if sym in stocks_data:
                    changes.append(stocks_data[sym].get("change_pct", 0))
            if changes:
                avg_change = sum(changes) / len(changes)
                sector_changes[sector] = avg_change
                self.sector_momentum_history[sector].append(avg_change)

        if not sector_changes:
            return AgentScore("SectorMomentum", 0, "NONE", "No sector data")

        # Dominant sector direction (3 bank sub-groups)
        bull_sectors = [s for s, c in sector_changes.items() if c > 0.3]
        bear_sectors = [s for s, c in sector_changes.items() if c < -0.3]

        if len(bull_sectors) >= 3:
            score += 4
            reasons.append(f"Broad_Bull({len(bull_sectors)} groups)")
        elif len(bull_sectors) >= 2:
            score += 2

        if len(bear_sectors) >= 3:
            score -= 4
            reasons.append(f"Broad_Bear({len(bear_sectors)} groups)")
        elif len(bear_sectors) >= 2:
            score -= 2

        # Key leadership (large private banks + PSU banks)
        priv = sector_changes.get("PRIVATE_LARGE", 0)
        psu = sector_changes.get("PSU", 0)

        if priv > 0.5 and psu > 0.3:
            score += 2
            reasons.append(f"PrivBanks+PSU_Lead({priv:.1f}%,{psu:.1f}%)")
        elif priv < -0.5 and psu < -0.3:
            score -= 2
            reasons.append(f"PrivBanks+PSU_Drag({priv:.1f}%,{psu:.1f}%)")

        # Sector rotation detection
        if len(bull_sectors) >= 2 and len(bear_sectors) >= 2:
            # Mixed signals — rotation happening
            if abs(score) <= 2:
                reasons.append("Rotation_Active")

        score = max(-10, min(10, score))
        direction = "BULL" if score > 0 else ("BEAR" if score < 0 else "NONE")
        return AgentScore("SectorMomentum", score, direction,
                          ", ".join(reasons) if reasons else "Neutral sectors")


# ---- Agent 2: Market Breadth ----

class MarketBreadthAgent:
    """Counts advance/decline across 50 stocks.
    Detects divergence: index up but breadth narrowing = weakness."""

    def __init__(self):
        self.breadth_history = deque(maxlen=60)

    def analyze(self, stocks_data: Dict, index_velocity: float = 0) -> AgentScore:
        if len(stocks_data) < 8:
            return AgentScore("MarketBreadth", 0, "NONE", "Insufficient stocks")

        score = 0
        reasons = []

        # Advance/Decline
        advancers = 0
        decliners = 0
        unchanged = 0

        for sym, data in stocks_data.items():
            change = data.get("change_pct", 0)
            if change > 0.1:
                advancers += 1
            elif change < -0.1:
                decliners += 1
            else:
                unchanged += 1

        total = advancers + decliners + unchanged
        if total == 0:
            return AgentScore("MarketBreadth", 0, "NONE", "No stocks")

        ad_ratio = advancers / total
        self.breadth_history.append(ad_ratio)

        # Strong breadth
        if ad_ratio > 0.7:
            score += 3
            reasons.append(f"Strong_Breadth({advancers}/{total})")
        elif ad_ratio > 0.55:
            score += 1
        elif ad_ratio < 0.3:
            score -= 3
            reasons.append(f"Weak_Breadth({advancers}/{total})")
        elif ad_ratio < 0.45:
            score -= 1

        # Divergence detection: index moving but breadth opposing
        if index_velocity > 20 and ad_ratio < 0.45:
            score -= 3
            reasons.append(f"DIVERGENCE: Index_UP but breadth {ad_ratio:.0%}")
        elif index_velocity < -20 and ad_ratio > 0.55:
            score += 3
            reasons.append(f"DIVERGENCE: Index_DOWN but breadth {ad_ratio:.0%}")

        # Breadth trend (narrowing or broadening)
        if len(self.breadth_history) >= 20:  # 60s at 3s
            old_avg = sum(list(self.breadth_history)[-20:-10]) / 10
            new_avg = sum(list(self.breadth_history)[-10:]) / 10

            if new_avg < old_avg - 0.1:
                score -= 1
                reasons.append("Breadth_Narrowing")
            elif new_avg > old_avg + 0.1:
                score += 1
                reasons.append("Breadth_Broadening")

        # Weighted heavyweight check (top 20 stocks by weight)
        weighted_sum = 0
        weight_total = 0
        for sym, weight in WEIGHT_MAP.items():
            if sym in stocks_data:
                weighted_sum += stocks_data[sym].get("change_pct", 0) * weight
                weight_total += weight

        if weight_total > 0:
            weighted_avg = weighted_sum / weight_total
            if weighted_avg > 0.5 and ad_ratio < 0.4:
                reasons.append(f"HW_Up({weighted_avg:.1f}%)_but_breadth_weak")
            elif weighted_avg < -0.5 and ad_ratio > 0.6:
                reasons.append(f"HW_Down({weighted_avg:.1f}%)_but_breadth_strong")

        score = max(-10, min(10, score))
        direction = "BULL" if score > 0 else ("BEAR" if score < 0 else "NONE")
        return AgentScore("MarketBreadth", score, direction,
                          ", ".join(reasons) if reasons else "Neutral breadth")


# ---- Agent 3: Stock Momentum Confirmation ----

class StockMomentumConfirmationAgent:
    """Tracks intraday highs and lows for the top 10 weighted stocks.
    Scores +5/-5 based on stocks at highs/lows."""

    def __init__(self):
        self.top_10 = ["HDFCBANK", "ICICIBANK", "SBIN", "AXISBANK", "KOTAKBANK", "INDUSINDBK", "BANKBARODA", "PNB", "CANBK", "FEDERALBNK"]

    def analyze(self, stocks_data: Dict) -> AgentScore:
        score = 0
        reasons = []
        
        at_highs = 0
        at_lows = 0
        
        for sym in self.top_10:
            if sym in stocks_data:
                data = stocks_data[sym]
                ltp = data.get("ltp", 0.0)
                ltp_history = data.get("ltp_history", [])
                
                # Use last 200 ticks
                if len(ltp_history) >= 200 and ltp > 0:
                    last_200 = ltp_history[-200:]
                    max_200 = max(last_200)
                    min_200 = min(last_200)
                    
                    if ltp >= max_200:
                        at_highs += 1
                    elif ltp <= min_200:
                        at_lows += 1
                        
        if at_highs >= 7:
            score += 5
            reasons.append(f"Top10_Highs({at_highs})")
        elif at_highs >= 5:
            score += 3
            reasons.append(f"Top10_Highs({at_highs})")
            
        if at_lows >= 7:
            score -= 5
            reasons.append(f"Top10_Lows({at_lows})")
        elif at_lows >= 5:
            score -= 3
            reasons.append(f"Top10_Lows({at_lows})")
            
        score = max(-5, min(5, score))
        direction = "BULL" if score > 0 else ("BEAR" if score < 0 else "NONE")
        
        return AgentScore("StockMomentum", score, direction,
                          ", ".join(reasons) if reasons else "Top 10 neutral")



# ---- Group 4 Orchestrator ----

class StockTrackerGroup:
    def __init__(self):
        self.sector = SectorMomentumAgent()
        self.breadth = MarketBreadthAgent()
        self.momentum = StockMomentumConfirmationAgent()

    def analyze(self, stocks_data: Dict, index_velocity: float = 0) -> GroupVerdict:
        a1 = self.sector.analyze(stocks_data)
        a2 = self.breadth.analyze(stocks_data, index_velocity)
        a3 = self.momentum.analyze(stocks_data)

        combined = a1.score + a2.score + a3.score
        combined = max(-25, min(25, combined))
        direction = "BULL" if combined > 0 else ("BEAR" if combined < 0 else "NONE")

        return GroupVerdict("G4_Stocks", combined, direction, [a1, a2, a3])
