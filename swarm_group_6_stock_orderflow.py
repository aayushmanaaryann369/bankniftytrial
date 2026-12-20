"""
Swarm Group 6: Stock Order Flow
Analyzes the 30-level depth of the 50 stocks (particularly heavyweights)
to detect institutional limit orders, bid-ask imbalances, and liquidity walls.
Has veto power over conflicting trades.
"""

import logging
from dataclasses import dataclass
from typing import Dict, Tuple

logger = logging.getLogger("SWARM.G6")

# The heavyweights matter most for order flow (BankNifty banks)
HEAVYWEIGHTS = ["HDFCBANK", "ICICIBANK", "SBIN", "AXISBANK", "KOTAKBANK", "INDUSINDBK", "BANKBARODA"]


@dataclass
class AgentScore:
    agent: str
    score: int
    direction: str
    reason: str

@dataclass
class Group6Verdict:
    group: str
    combined_score: int
    direction: str
    agents: list
    imbalance_ratio: float
    wall_status: str


class StockOrderFlowGroup:
    def __init__(self):
        self.last_score = 0

    def analyze(self, stocks_data: Dict[str, Dict]) -> Group6Verdict:
        if not stocks_data:
            return Group6Verdict(0, "NEUTRAL", 1.0, "NO_DATA")

        total_heavyweight_bid_qty = 0
        total_heavyweight_ask_qty = 0

        # Scan for massive liquidity walls in heavyweights
        bear_wall_detected = False
        bull_wall_detected = False

        for hw in HEAVYWEIGHTS:
            data = stocks_data.get(hw)
            if not data:
                continue

            # In data_capture.py, we only capture total_bid_qty and total_ask_qty,
            # but if we wanted full 30 levels we would need bids/asks arrays.
            # Wait, data_capture.py _build_stocks_data currently does NOT include bids/asks in the packet!
            # It just calculates total_bid_qty and total_ask_qty.
            # Let's use the totals as a proxy for the 30-level order book.

            hw_bid = data.get("total_bid_qty", 0)
            hw_ask = data.get("total_ask_qty", 0)

            total_heavyweight_bid_qty += hw_bid
            total_heavyweight_ask_qty += hw_ask

            # Wall detection: If one side is > 3x the other side and absolute size is huge
            # Assuming a heavily traded stock has typical 100k-500k in the 30-level book
            # Let's use a dynamic ratio approach
            if hw_ask > (hw_bid * 3) and hw_ask > 200000:
                bear_wall_detected = True
            elif hw_bid > (hw_ask * 3) and hw_bid > 200000:
                bull_wall_detected = True

        score = 0
        imbalance_ratio = 1.0
        wall_status = "NONE"

        if total_heavyweight_ask_qty > 0 and total_heavyweight_bid_qty > 0:
            imbalance_ratio = total_heavyweight_bid_qty / total_heavyweight_ask_qty

            if imbalance_ratio > 1.5:
                score += 5
                wall_status = "BULL_BIASED"
            elif imbalance_ratio < 0.66:
                score -= 5
                wall_status = "BEAR_BIASED"

            if imbalance_ratio > 2.5:
                score += 4
                wall_status = "BULL_HEAVY"
            elif imbalance_ratio < 0.4:
                score -= 4
                wall_status = "BEAR_HEAVY"

        if bull_wall_detected and not bear_wall_detected:
            score += 3
            wall_status = "BULL_WALL"
        elif bear_wall_detected and not bull_wall_detected:
            score -= 3
            wall_status = "BEAR_WALL"

        # Cap score between -12 and +12
        score = max(-12, min(12, score))
        self.last_score = score

        direction = "NEUTRAL"
        if score > 4:
            direction = "BULL"
        elif score < -4:
            direction = "BEAR"

        return Group6Verdict(
            group="G6_Stocks",
            combined_score=score,
            direction=direction,
            agents=[AgentScore("OrderFlow", score, direction, f"Ratio:{imbalance_ratio:.2f} {wall_status}")],
            imbalance_ratio=round(imbalance_ratio, 2),
            wall_status=wall_status
        )
