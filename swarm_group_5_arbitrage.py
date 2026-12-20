"""
Swarm Group 5: Arbitrage Scanner — THE KEY GROUP
3 Agents: Cash-Futures Gap, Index-Constituent Divergence, Cross-Segment Verdict
Detects real-time price gaps between index, stocks, futures, and options
to generate BUY or SELL option trade signals.
Each agent scores -10 to +10.
"""

import logging
from collections import deque
from dataclasses import dataclass
from typing import Dict, List, Optional

from instrument_resolver import WEIGHT_MAP

logger = logging.getLogger("SWARM.G5_Arbitrage")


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
    # Extra fields for arbitrage context
    arb_type: str = ""     # "CASH_FUT_GAP", "CONSTITUENT_DIV", "MULTI_SEGMENT"
    arb_detail: str = ""   # Human-readable gap description


# ---- Agent 1: Cash-Futures Gap ----

class CashFuturesGapAgent:
    """Monitors fair value gap between index spot and all 3 futures.
    Abnormal premium = institutional positioning visible.

    Uses an ADAPTIVE baseline (rolling mean/stdev of observed premium) instead of
    hardcoded point bands, so it auto-calibrates to the instrument and to
    days-to-expiry. Works for BankNifty, Nifty, or any index without retuning.

    Premium spiking above its own recent baseline -> institutions buying futures -> bullish
    Premium dropping below its own recent baseline -> institutions selling futures -> bearish"""

    def __init__(self):
        self.gap_history = deque(maxlen=360)  # 30 min

    def analyze(self, futures_data: List[Dict], index_ltp: float) -> AgentScore:
        if not futures_data or index_ltp == 0:
            return AgentScore("CashFutGap", 0, "NONE", "No data")

        score = 0
        reasons = []

        near = futures_data[0]
        near_premium = near.get("premium_to_spot", 0)
        self.gap_history.append(near_premium)

        if len(self.gap_history) < 20:  # 60s warmup at 3s
            return AgentScore("CashFutGap", 0, "NONE", "Warmup")

        # Near-month premium analysis — ADAPTIVE baseline (auto-calibrates to
        # instrument + days-to-expiry; no hardcoded Nifty/BankNifty point bands)
        gaps = list(self.gap_history)
        baseline = sum(gaps) / len(gaps)
        std = (sum((g - baseline) ** 2 for g in gaps) / len(gaps)) ** 0.5
        band = max(std * 1.5, 15.0)  # adaptive band with a floor to suppress noise
        dev = near_premium - baseline

        if dev > band * 2:
            score += 4
            reasons.append(f"Premium_Spike(+{dev:.0f} vs base {baseline:.0f})")
        elif dev > band:
            score += 2
            reasons.append(f"Premium_Above(+{dev:.0f})")
        elif dev < -band * 2:
            score -= 4
            reasons.append(f"Premium_Drop({dev:.0f} vs base {baseline:.0f})")
        elif dev < -band:
            score -= 2
            reasons.append(f"Premium_Below({dev:.0f})")

        # Rate of change of gap (is gap widening or narrowing?)
        if len(gaps) >= 20:  # 60s at 3s
            gap_60s = gaps[-20]
            gap_change = near_premium - gap_60s
            if gap_change > 25:
                score += 2
                reasons.append(f"Gap_Widening(+{gap_change:.0f})")
            elif gap_change < -25:
                score -= 2
                reasons.append(f"Gap_Narrowing({gap_change:.0f})")

        # Multi-month term structure anomaly
        if len(futures_data) >= 3:
            prems = [f.get("premium_to_spot", 0) for f in futures_data]
            # Normal: prems[0] < prems[1] < prems[2] (contango)
            if prems[0] > prems[1]:
                score -= 1
                reasons.append("Near_Over_Mid(Inversion)")
            if prems[0] > 0 and prems[2] > 0:
                if prems[2] < prems[0]:
                    score -= 2
                    reasons.append("Backwardation")

        score = max(-10, min(10, score))
        direction = "BULL" if score > 0 else ("BEAR" if score < 0 else "NONE")
        return AgentScore("CashFutGap", score, direction,
                          ", ".join(reasons) if reasons else f"Normal premium ({near_premium:.0f})")


# ---- Agent 2: Index-Constituent Divergence ----

class IndexConstituentDivergenceAgent:
    """Detects when 50 stock basket movement diverges from index.
    If heavyweight stocks decline but index is flat → index will catch down.
    Uses real free-float weights for accuracy."""

    def __init__(self):
        self.divergence_history = deque(maxlen=60)

    def analyze(self, stocks_data: Dict, index_data: Dict) -> AgentScore:
        if len(stocks_data) < 8:
            return AgentScore("ConstituentDiv", 0, "NONE", "Insufficient stocks")

        score = 0
        reasons = []

        index_ltp = index_data.get("ltp", 0)
        if index_ltp == 0:
            return AgentScore("ConstituentDiv", 0, "NONE", "No index data")

        # Calculate weighted basket change
        weighted_change = 0
        total_weight = 0
        for sym, weight in WEIGHT_MAP.items():
            if sym in stocks_data:
                change = stocks_data[sym].get("change_pct", 0)
                weighted_change += change * weight
                total_weight += weight

        if total_weight == 0:
            return AgentScore("ConstituentDiv", 0, "NONE", "No weight data")

        basket_change = weighted_change / total_weight

        # Index change — use open price if available, else deque-based fallback
        prices = index_data.get("prices", [])
        if len(prices) < 20:  # 60s warmup at 3s
            return AgentScore("ConstituentDiv", 0, "NONE", "Warmup")

        index_open = index_data.get("open_price", 0)
        index_change_pct = 0
        if index_open > 0 and prices[-1] > 0:
            # Use actual day's open price — immune to deque wrapping
            index_change_pct = (prices[-1] - index_open) / index_open * 100
        elif len(prices) >= 100 and prices[-100] > 0:
            # Fallback: 5-min window (100 ticks at 3s)
            index_change_pct = (prices[-1] - prices[-100]) / prices[-100] * 100
        elif len(prices) >= 2 and prices[0] > 0:
            index_change_pct = (prices[-1] - prices[0]) / prices[0] * 100

        divergence = basket_change - index_change_pct
        self.divergence_history.append(divergence)

        # Significant divergence
        if abs(divergence) > 0.3:
            if divergence > 0:
                # Basket outperforming index → index will catch up (bullish)
                score += 3
                reasons.append(f"Basket_Leading(+{divergence:.2f}%)")
            else:
                # Basket underperforming index → index will catch down (bearish)
                score -= 3
                reasons.append(f"Basket_Lagging({divergence:.2f}%)")

        elif abs(divergence) > 0.15:
            if divergence > 0:
                score += 1
            else:
                score -= 1

        # Divergence trend (is it getting worse?)
        divs = list(self.divergence_history)
        if len(divs) >= 10:  # 30s at 3s
            old_div = divs[-10]
            if abs(divergence) > abs(old_div) and divergence * old_div > 0:
                if divergence > 0:
                    score += 2
                    reasons.append("Divergence_Growing")
                else:
                    score -= 2
                    reasons.append("Divergence_Growing")

        score = max(-10, min(10, score))
        direction = "BULL" if score > 0 else ("BEAR" if score < 0 else "NONE")
        return AgentScore("ConstituentDiv", score, direction,
                          ", ".join(reasons) if reasons else "No divergence")


# ---- Agent 3: Cross-Segment Verdict ----

class CrossSegmentVerdictAgent:
    """The orchestrator. Takes signals from ALL other groups and
    produces the final arbitrage opportunity signal.
    Determines BUY vs SELL based on cross-segment confirmation."""

    def analyze(self, g1_verdict, g2_verdict, g3_verdict, g4_verdict,
                gap_score: int, div_score: int) -> AgentScore:
        """
        Args:
            g1_verdict: GroupVerdict from Index Tracker
            g2_verdict: GroupVerdict from Futures Analyser
            g3_verdict: GroupVerdict from Options Analyser
            g4_verdict: GroupVerdict from Stock Tracker
            gap_score: Score from CashFuturesGapAgent
            div_score: Score from IndexConstituentDivergenceAgent
        """
        score = 0
        reasons = []

        # Cross-segment alignment check
        directions = [
            g1_verdict.direction,
            g2_verdict.direction,
            g3_verdict.direction,
            g4_verdict.direction,
        ]

        bull_count = sum(1 for d in directions if d == "BULL")
        bear_count = sum(1 for d in directions if d == "BEAR")

        # Strong multi-segment alignment
        if bull_count >= 3:
            score += 4
            reasons.append(f"Multi_Align_BULL({bull_count}/4)")
        elif bull_count >= 2 and bear_count == 0:
            score += 2
            reasons.append(f"Partial_BULL({bull_count}/4)")

        if bear_count >= 3:
            score -= 4
            reasons.append(f"Multi_Align_BEAR({bear_count}/4)")
        elif bear_count >= 2 and bull_count == 0:
            score -= 2
            reasons.append(f"Partial_BEAR({bear_count}/4)")

        # Gap + Divergence confirmation
        if gap_score > 0 and div_score > 0:
            score += 3
            reasons.append("Gap+Div_Confirm_BULL")
        elif gap_score < 0 and div_score < 0:
            score -= 3
            reasons.append("Gap+Div_Confirm_BEAR")
        elif gap_score * div_score < 0:
            # Gap and divergence conflicting — reduce confidence
            score = int(score * 0.5)
            reasons.append("Gap_Div_Conflict")

        # Strength of conviction from other groups
        total_strength = (abs(g1_verdict.combined_score) +
                          abs(g2_verdict.combined_score) +
                          abs(g3_verdict.combined_score) +
                          abs(g4_verdict.combined_score))

        if total_strength > 40:
            if score > 0:
                score += 2
                reasons.append(f"Strong_Conviction({total_strength})")
            elif score < 0:
                score -= 2
                reasons.append(f"Strong_Conviction({total_strength})")

        score = max(-10, min(10, score))
        direction = "BULL" if score > 0 else ("BEAR" if score < 0 else "NONE")
        return AgentScore("CrossSegment", score, direction,
                          ", ".join(reasons) if reasons else "No cross-segment signal")


# ---- Group 5 Orchestrator ----

class ArbitrageScannerGroup:
    def __init__(self):
        self.cash_fut_gap = CashFuturesGapAgent()
        self.constituent_div = IndexConstituentDivergenceAgent()
        self.cross_segment = CrossSegmentVerdictAgent()

    def analyze(self, futures_data: List[Dict], index_data: Dict,
                stocks_data: Dict, index_ltp: float,
                g1_verdict, g2_verdict, g3_verdict, g4_verdict) -> GroupVerdict:

        a1 = self.cash_fut_gap.analyze(futures_data, index_ltp)
        a2 = self.constituent_div.analyze(stocks_data, index_data)
        a3 = self.cross_segment.analyze(
            g1_verdict, g2_verdict, g3_verdict, g4_verdict,
            a1.score, a2.score
        )

        combined = a1.score + a2.score + a3.score
        combined = max(-30, min(30, combined))
        direction = "BULL" if combined > 0 else ("BEAR" if combined < 0 else "NONE")

        # Build arbitrage context description
        arb_type = ""
        arb_detail = ""
        if abs(a1.score) >= 3:
            arb_type = "CASH_FUT_GAP"
            arb_detail = a1.reason
        elif abs(a2.score) >= 3:
            arb_type = "CONSTITUENT_DIV"
            arb_detail = a2.reason
        if abs(a3.score) >= 3:
            arb_type = "MULTI_SEGMENT"
            arb_detail = a3.reason

        return GroupVerdict(
            group="G5_Arbitrage",
            combined_score=combined,
            direction=direction,
            agents=[a1, a2, a3],
            arb_type=arb_type,
            arb_detail=arb_detail
        )
