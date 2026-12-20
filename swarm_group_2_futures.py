"""
Swarm Group 2: Futures Analyser
3 Agents: Premium Spread, Volume & OI, Depth (30-level)
Tracks all 3 Nifty futures contracts for institutional flow.
Each agent scores -10 to +10.
"""

import logging
from collections import deque
from dataclasses import dataclass
from typing import Dict, List

logger = logging.getLogger("SWARM.G2_Futures")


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


# ---- Agent 1: Premium Spread ----

class PremiumSpreadAgent:
    """Tracks premium/discount of all 3 futures to spot.
    Premium expansion = bullish institutional flow.
    Premium contraction = bearish flow.
    Also monitors term structure (near vs far month)."""

    def __init__(self):
        self.premium_history = deque(maxlen=360)  # 30 min

    def analyze(self, futures_data: List[Dict], index_ltp: float) -> AgentScore:
        if not futures_data or index_ltp == 0:
            return AgentScore("PremiumSpread", 0, "NONE", "No data")

        near = futures_data[0]
        premium = near.get("premium_to_spot", 0)
        self.premium_history.append(premium)

        score = 0
        reasons = []

        prems = list(self.premium_history)
        if len(prems) < 20:  # 60s warmup at 3s
            return AgentScore("PremiumSpread", 0, "NONE", "Warmup")

        # Rate of change of premium (60s window = 20 ticks at 3s)
        prem_now = prems[-1]
        prem_60s = prems[-20] if len(prems) >= 20 else prems[0]
        prem_change = prem_now - prem_60s

        # 2-minute RoC
        prem_120s = prems[-40] if len(prems) >= 40 else prems[0]
        prem_change_2m = prem_now - prem_120s

        if prem_change_2m > 70:
            score += 4
            reasons.append(f"Prem_Expand(+{prem_change_2m:.0f})")
        elif prem_change_2m > 35:
            score += 2
            reasons.append(f"Prem_Up(+{prem_change_2m:.0f})")
        elif prem_change_2m < -70:
            score -= 4
            reasons.append(f"Prem_Contract({prem_change_2m:.0f})")
        elif prem_change_2m < -35:
            score -= 2
            reasons.append(f"Prem_Down({prem_change_2m:.0f})")

        # Term structure: compare near vs far month premium
        if len(futures_data) >= 2:
            near_prem = near.get("premium_to_spot", 0)
            far_prem = futures_data[-1].get("premium_to_spot", 0)
            if far_prem > 0 and near_prem > 0:
                # Normal: far > near (contango). Inverted = bearish
                if near_prem > far_prem + 45:
                    score -= 2
                    reasons.append("Backwardation")
                elif far_prem > near_prem + 115:
                    score += 1
                    reasons.append("Steep_Contango")

        score = max(-10, min(10, score))
        direction = "BULL" if score > 0 else ("BEAR" if score < 0 else "NONE")
        return AgentScore("PremiumSpread", score, direction,
                          ", ".join(reasons) if reasons else "Neutral premium")


# ---- Agent 2: Volume & OI ----

class VolumeOIAgent:
    """Monitors OI build-up/liquidation and volume surges across futures.
    Adapted from nifty_brain_4_oi.py with %/minute normalization."""

    def analyze(self, futures_data: List[Dict]) -> AgentScore:
        if not futures_data:
            return AgentScore("VolumeOI", 0, "NONE", "No data")

        near = futures_data[0]
        oi_hist = near.get("oi_history", [])
        vol_hist = near.get("volume_history", [])
        bid_hist = near.get("bid_history", [])
        ask_hist = near.get("ask_history", [])

        if len(oi_hist) < 20:  # 60s warmup at 3s
            return AgentScore("VolumeOI", 0, "NONE", "Warmup")

        score = 0
        reasons = []

        # OI rate of change (%/minute)
        oi_now = oi_hist[-1]
        oi_60s = oi_hist[-20] if len(oi_hist) >= 20 else oi_hist[0]
        oi_base = (oi_now + oi_60s) / 2 if (oi_now + oi_60s) > 0 else 1
        oi_pct_change = (oi_now - oi_60s) / oi_base * 100

        # Bid/Ask dominance
        if len(bid_hist) >= 20 and len(ask_hist) >= 20:
            bid_now = bid_hist[-1]
            bid_60s = bid_hist[-20]
            ask_now = ask_hist[-1]
            ask_60s = ask_hist[-20]

            bid_base = (bid_now + bid_60s) / 2 if (bid_now + bid_60s) > 0 else 1
            ask_base = (ask_now + ask_60s) / 2 if (ask_now + ask_60s) > 0 else 1
            bid_pct = (bid_now - bid_60s) / bid_base * 100
            ask_pct = (ask_now - ask_60s) / ask_base * 100

            # OI Rising = position building
            if oi_pct_change > 0.15:
                if bid_pct > 5 and bid_pct > ask_pct:
                    score += 3
                    reasons.append(f"OI_Build_Bull({oi_pct_change:.2f}%/m)")
                    if ask_pct < -3:
                        score += 2
                        reasons.append("Ask_Decay")
                elif ask_pct > 5 and ask_pct > bid_pct:
                    score -= 3
                    reasons.append(f"OI_Build_Bear({oi_pct_change:.2f}%/m)")
                    if bid_pct < -3:
                        score -= 2
                        reasons.append("Bid_Decay")

            # OI Crashing = forced liquidation
            elif oi_pct_change < -0.20:
                if bid_pct < -3 and bid_pct < ask_pct:
                    score -= 3
                    reasons.append(f"OI_Crash_Bear({oi_pct_change:.2f}%/m)")
                elif ask_pct < -3 and ask_pct < bid_pct:
                    score += 3
                    reasons.append(f"OI_Crash_Bull({oi_pct_change:.2f}%/m)")

        # Volume surge detection
        if len(vol_hist) >= 20:
            vol_now = vol_hist[-1]
            vol_60s = vol_hist[-20]
            vol_delta = vol_now - vol_60s
            avg_vol_delta = sum(vol_hist[i] - vol_hist[i-1]
                                for i in range(1, min(len(vol_hist), 20))) / min(len(vol_hist)-1, 19)

            if avg_vol_delta > 0 and vol_delta > avg_vol_delta * 2:
                # Volume surge — confirms current direction
                if score > 0:
                    score += 1
                    reasons.append("Vol_Surge_Confirm")
                elif score < 0:
                    score -= 1
                    reasons.append("Vol_Surge_Confirm")

        score = max(-10, min(10, score))
        direction = "BULL" if score > 0 else ("BEAR" if score < 0 else "NONE")
        return AgentScore("VolumeOI", score, direction,
                          ", ".join(reasons) if reasons else "Neutral OI")


# ---- Agent 3: Depth (30-level) ----

class FuturesDepthAgent:
    """Analyzes 30-level order book of near-month future.
    Distance-weighted imbalance, wall detection, consumption.
    Adapted from nifty_brain_3_poc.py."""

    def __init__(self):
        self.wb_history = deque(maxlen=60)
        self.wa_history = deque(maxlen=60)
        self.score_history = deque(maxlen=10)

    def analyze(self, futures_data: List[Dict]) -> AgentScore:
        if not futures_data:
            return AgentScore("FuturesDepth", 0, "NONE", "No data")

        near = futures_data[0]
        ltp = near.get("ltp", 0)
        bids = near.get("bids", [])
        asks = near.get("asks", [])

        if ltp == 0 or not bids or not asks:
            return AgentScore("FuturesDepth", 0, "NONE", "No depth")

        # Distance-weighted volume (denominator=1.0 for index)
        w_bid = sum(b.get("qty", 0) / (abs(ltp - b.get("price", ltp)) + 1.0)
                     for b in bids if b.get("price", 0) > 0)
        w_ask = sum(a.get("qty", 0) / (abs(a.get("price", ltp) - ltp) + 1.0)
                     for a in asks if a.get("price", 0) > 0)

        self.wb_history.append(w_bid)
        self.wa_history.append(w_ask)

        if len(self.wb_history) < 20:  # 60s warmup at 3s
            return AgentScore("FuturesDepth", 0, "NONE", "Warmup")

        score = 0
        reasons = []

        # Rate of change over 60s (20 ticks at 3s)
        wb_vals = list(self.wb_history)
        wa_vals = list(self.wa_history)

        wb_now = wb_vals[-1]
        wb_old = wb_vals[-20] if len(wb_vals) >= 20 else wb_vals[0]
        wa_now = wa_vals[-1]
        wa_old = wa_vals[-20] if len(wa_vals) >= 20 else wa_vals[0]

        wb_slope = (wb_now - wb_old) / 20  # per tick
        wa_slope = (wa_now - wa_old) / 20

        # Bullish: ask consumed, bid holds
        if wa_slope < -2.0 and wb_slope > -1.0:
            score += 3
            reasons.append(f"Ask_Consumed({wa_slope:.1f})")
            if wa_slope < -4.0 and wb_slope > -0.5:
                score += 2
                reasons.append("Aggressive")

        # Bearish: bid consumed, ask holds
        elif wb_slope < -2.0 and wa_slope > -1.0:
            score -= 3
            reasons.append(f"Bid_Consumed({wb_slope:.1f})")
            if wb_slope < -4.0 and wa_slope > -0.5:
                score -= 2
                reasons.append("Aggressive")

        # Imbalance ratio
        if w_bid + w_ask > 0:
            imbalance = (w_bid - w_ask) / (w_bid + w_ask)
            if imbalance > 0.3:
                score += 2
                reasons.append(f"Bid_Dominant({imbalance:.2f})")
            elif imbalance < -0.3:
                score -= 2
                reasons.append(f"Ask_Dominant({imbalance:.2f})")

        score = max(-10, min(10, score))
        
        self.score_history.append(score)
        smoothed_score = int(sum(self.score_history) / len(self.score_history))

        direction = "BULL" if smoothed_score > 0 else ("BEAR" if smoothed_score < 0 else "NONE")
        return AgentScore("FuturesDepth", smoothed_score, direction,
                          ", ".join(reasons) if reasons else "Balanced depth")


# ---- Agent 4: Cumulative Volume Delta ----

class CumulativeVolumeDeltaAgent:
    """Tracks Cumulative Volume Delta (CVD) based on trade execution side.
    Rising CVD = bullish (aggressor buying), Falling CVD = bearish (aggressor selling)."""

    def __init__(self):
        self.cvd = 0.0
        self.cvd_history = deque(maxlen=100)

    def analyze(self, futures_data: List[Dict]) -> AgentScore:
        if not futures_data:
            return AgentScore("CumulativeVolumeDelta", 0, "NONE", "No data")

        near = futures_data[0]
        ltp = near.get("ltp", 0)
        ltq = near.get("ltq", 0)
        bids = near.get("bids", [])
        asks = near.get("asks", [])

        if ltp == 0 or not bids or not asks:
            if self.cvd_history:
                self.cvd_history.append(self.cvd)
            return AgentScore("CumulativeVolumeDelta", 0, "NONE", "Missing depth data")

        ask1_price = asks[0].get("price", 0)
        bid1_price = bids[0].get("price", 0)

        if ltq > 0:
            if ltp >= ask1_price and ask1_price > 0:
                self.cvd += ltq
            elif ltp <= bid1_price and bid1_price > 0:
                self.cvd -= ltq

        self.cvd_history.append(self.cvd)

        if len(self.cvd_history) < 20:
            return AgentScore("CumulativeVolumeDelta", 0, "NONE", "Warmup")

        cvd_now = self.cvd_history[-1]
        cvd_20 = self.cvd_history[-20]
        delta = cvd_now - cvd_20

        score = 0
        reasons = []

        if delta > 0:
            score += 3
            reasons.append(f"CVD_Rising({delta})")
        elif delta < 0:
            score -= 3
            reasons.append(f"CVD_Falling({delta})")

        score = max(-5, min(5, score))
        direction = "BULL" if score > 0 else ("BEAR" if score < 0 else "NONE")
        return AgentScore("CumulativeVolumeDelta", score, direction,
                          ", ".join(reasons) if reasons else "Neutral CVD")


# ---- Agent 5: Exchange Flow ----

class ExchangeFlowAgent:
    """Tracks the Total Buy Quantity to Total Sell Quantity (TBQ/TSQ) ratio."""

    def __init__(self):
        self.ratio_history = deque(maxlen=10)

    def analyze(self, futures_data: List[Dict]) -> AgentScore:
        if not futures_data:
            return AgentScore("ExchangeFlow", 0, "NONE", "No data")

        near = futures_data[0]
        tbq = near.get("tbq", 0)
        tsq = near.get("tsq", 0)

        if tbq == 0 and tsq == 0:
            return AgentScore("ExchangeFlow", 0, "NONE", "No flow data")

        ratio = tbq / tsq if tsq > 0 else (tbq / 1.0 if tbq > 0 else 1.0)
        self.ratio_history.append(ratio)

        if len(self.ratio_history) < 10:
            return AgentScore("ExchangeFlow", 0, "NONE", "Warmup")

        avg_ratio = sum(self.ratio_history) / len(self.ratio_history)

        score = 0
        reasons = []

        if avg_ratio > 1.5:
            score += 5
            reasons.append(f"Strong_Buy_Flow({avg_ratio:.2f})")
        elif avg_ratio > 1.2:
            score += 2
            reasons.append(f"Buy_Flow({avg_ratio:.2f})")
        elif avg_ratio < 0.67:
            score -= 5
            reasons.append(f"Strong_Sell_Flow({avg_ratio:.2f})")
        elif avg_ratio < 0.83:
            score -= 2
            reasons.append(f"Sell_Flow({avg_ratio:.2f})")

        score = max(-7, min(7, score))
        direction = "BULL" if score > 0 else ("BEAR" if score < 0 else "NONE")
        return AgentScore("ExchangeFlow", score, direction,
                          ", ".join(reasons) if reasons else "Neutral Flow")


# ---- Agent 6: Spread Squeeze Detector ----

class SpreadSqueezeAgent:
    """Detects spread squeeze: futures spread tightens while options spread widens."""

    def __init__(self):
        self.fut_spread_history = deque(maxlen=30)
        self.opt_spread_history = deque(maxlen=30)

    def analyze(self, futures_data: List[Dict], options_data: Dict, atm_strike: int) -> AgentScore:
        if not futures_data or not options_data or atm_strike == 0:
            return AgentScore("SpreadSqueeze", 0, "NONE", "No data")

        near = futures_data[0]
        bids = near.get("bids", [])
        asks = near.get("asks", [])
        
        if not bids or not asks:
            return AgentScore("SpreadSqueeze", 0, "NONE", "No depth")

        fut_ask = asks[0].get("price", 0)
        fut_bid = bids[0].get("price", 0)
        if fut_ask == 0 or fut_bid == 0:
            return AgentScore("SpreadSqueeze", 0, "NONE", "Invalid depth")
            
        fut_spread = fut_ask - fut_bid
        self.fut_spread_history.append(fut_spread)

        atm_data = options_data.get(atm_strike, {})
        ce = atm_data.get("CE", {})
        pe = atm_data.get("PE", {})

        def get_spread(opt_data):
            if "spread" in opt_data:
                return opt_data["spread"]
            o_bids = opt_data.get("bids", [])
            o_asks = opt_data.get("asks", [])
            if o_bids and o_asks:
                b_price = o_bids[0].get("price", 0)
                a_price = o_asks[0].get("price", 0)
                if a_price > 0 and b_price > 0:
                    return a_price - b_price
            return None

        ce_spread = get_spread(ce)
        pe_spread = get_spread(pe)
        
        if ce_spread is not None and pe_spread is not None:
            avg_opt_spread = (ce_spread + pe_spread) / 2
            self.opt_spread_history.append(avg_opt_spread)
        else:
            if len(self.opt_spread_history) > 0:
                self.opt_spread_history.append(self.opt_spread_history[-1])
                
        if len(self.fut_spread_history) < 30 or len(self.opt_spread_history) < 30:
            return AgentScore("SpreadSqueeze", 0, "NONE", "Warmup")

        sorted_fut = sorted(list(self.fut_spread_history))
        sorted_opt = sorted(list(self.opt_spread_history))
        
        fut_20th = sorted_fut[int(0.2 * len(sorted_fut))]
        opt_80th = sorted_opt[int(0.8 * len(sorted_opt))]

        curr_fut_spread = self.fut_spread_history[-1]
        curr_opt_spread = self.opt_spread_history[-1]

        score = 0
        reasons = []

        if curr_fut_spread <= fut_20th and curr_opt_spread >= opt_80th:
            ltp = near.get("ltp", 0)
            w_bid = sum(b.get("qty", 0) / (abs(ltp - b.get("price", ltp)) + 1.0)
                         for b in bids if b.get("price", 0) > 0)
            w_ask = sum(a.get("qty", 0) / (abs(a.get("price", ltp) - ltp) + 1.0)
                         for a in asks if a.get("price", 0) > 0)
                         
            if w_bid > w_ask:
                score += 4
                reasons.append("Squeeze_Bullish_Imbalance")
            elif w_ask > w_bid:
                score -= 4
                reasons.append("Squeeze_Bearish_Imbalance")
            else:
                reasons.append("Squeeze_Detected_Neutral")
        
        direction = "BULL" if score > 0 else ("BEAR" if score < 0 else "NONE")
        return AgentScore("SpreadSqueeze", score, direction,
                          ", ".join(reasons) if reasons else "No Squeeze")


# ---- Group 2 Orchestrator ----

class FuturesAnalyserGroup:
    def __init__(self):
        self.premium = PremiumSpreadAgent()
        self.volume_oi = VolumeOIAgent()
        self.depth = FuturesDepthAgent()
        self.cvd = CumulativeVolumeDeltaAgent()
        self.flow = ExchangeFlowAgent()
        self.squeeze = SpreadSqueezeAgent()

    def analyze(self, futures_data: List[Dict], index_ltp: float, options_data: Dict = None, atm_strike: int = 0) -> GroupVerdict:
        a1 = self.premium.analyze(futures_data, index_ltp)
        a2 = self.volume_oi.analyze(futures_data)
        a3 = self.depth.analyze(futures_data)
        a4 = self.cvd.analyze(futures_data)
        a5 = self.flow.analyze(futures_data)
        a6 = self.squeeze.analyze(futures_data, options_data, atm_strike)

        combined = a1.score + a2.score + a3.score + a4.score + a5.score + a6.score
        combined = max(-46, min(46, combined))
        direction = "BULL" if combined > 0 else ("BEAR" if combined < 0 else "NONE")
        return GroupVerdict("G2_Futures", combined, direction, [a1, a2, a3, a4, a5, a6])