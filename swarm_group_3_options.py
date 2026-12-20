"""
Swarm Group 3: Options Analyser
3 Agents: Option Greeks, Options OI, Options Flow
Tracks all 10 subscribed option strikes (20 instruments).
Uses REAL data from Upstox only — no synthetic/theoretical values.
Each agent scores -10 to +10.
"""

import logging
from collections import deque
from dataclasses import dataclass
from typing import Dict, List

logger = logging.getLogger("SWARM.G3_Options")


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


# ---- Agent 1: Option Greeks ----

class OptionGreeksAgent:
    """Uses real option Greeks (delta, theta, gamma, vega) from Upstox WS feed.
    Replaces the old IVSkewAgent which relied on IV that was always zero.
    
    Signals:
    - Delta Tilt: CE delta vs PE delta across ATM±2 → directional bias
    - Theta Advantage: asymmetric theta decay → which side is winning
    - Gamma Surge: high gamma = big move imminent → amplifier
    - Vega Expansion: rising vega = uncertainty → amplifier with delta direction
    
    Falls back to PCR from OI if all Greeks are zero (data not arriving)."""

    def __init__(self):
        self.pcr_history = deque(maxlen=100)  # 5 min of PCR values at 3s

    def analyze(self, options_data: Dict, atm_strike: int) -> AgentScore:
        if not options_data or atm_strike == 0:
            return AgentScore("OptionGreeks", 0, "NONE", "No data")

        score = 0
        reasons = []

        # Collect Greeks and OI from ATM ± 2 strikes
        atm_range = [atm_strike + i * 100 for i in range(-2, 3)]
        
        ce_deltas = []
        pe_deltas = []
        ce_thetas = []
        pe_thetas = []
        gammas = []
        vegas = []
        total_ce_oi = 0
        total_pe_oi = 0
        greeks_available = False

        for strike in atm_range:
            if strike not in options_data:
                continue
            strike_data = options_data[strike]
            ce = strike_data.get("CE", {})
            pe = strike_data.get("PE", {})

            # Collect Greeks
            ce_delta = ce.get("delta", 0)
            pe_delta = pe.get("delta", 0)
            ce_theta = ce.get("theta", 0)
            pe_theta = pe.get("theta", 0)
            ce_gamma = ce.get("gamma", 0)
            pe_gamma = pe.get("gamma", 0)
            ce_vega = ce.get("vega", 0)
            pe_vega = pe.get("vega", 0)

            if ce_delta != 0 or pe_delta != 0:
                greeks_available = True

            if ce_delta != 0: ce_deltas.append(ce_delta)
            if pe_delta != 0: pe_deltas.append(pe_delta)
            if ce_theta != 0: ce_thetas.append(ce_theta)
            if pe_theta != 0: pe_thetas.append(pe_theta)
            if ce_gamma != 0: gammas.append(ce_gamma)
            if pe_gamma != 0: gammas.append(pe_gamma)
            if ce_vega != 0: vegas.append(ce_vega)
            if pe_vega != 0: vegas.append(pe_vega)

            total_ce_oi += ce.get("oi", 0)
            total_pe_oi += pe.get("oi", 0)

        # --- Greeks-based scoring (only if data arrives) ---
        if greeks_available and ce_deltas and pe_deltas:
            # Delta Tilt: compare magnitude of CE deltas vs PE deltas
            avg_ce_delta = sum(ce_deltas) / len(ce_deltas)  # positive for CEs
            avg_pe_delta = sum(pe_deltas) / len(pe_deltas)  # negative for PEs

            # Net delta: positive = call-heavy (bullish), negative = put-heavy (bearish)
            net_delta = avg_ce_delta + avg_pe_delta  # CE delta is +, PE delta is -
            if net_delta > 0.15:
                score += 3
                reasons.append(f"Delta_Bull({net_delta:.2f})")
            elif net_delta > 0.05:
                score += 1
                reasons.append(f"Mild_Delta_Bull({net_delta:.2f})")
            elif net_delta < -0.15:
                score -= 3
                reasons.append(f"Delta_Bear({net_delta:.2f})")
            elif net_delta < -0.05:
                score -= 1
                reasons.append(f"Mild_Delta_Bear({net_delta:.2f})")

            # Theta Advantage: which side is decaying faster?
            if ce_thetas and pe_thetas:
                avg_ce_theta = sum(ce_thetas) / len(ce_thetas)
                avg_pe_theta = sum(pe_thetas) / len(pe_thetas)
                # Both thetas are negative. More negative = faster decay.
                # If PE theta more negative → puts decaying faster → bullish support
                theta_diff = avg_pe_theta - avg_ce_theta  # negative = PEs decaying faster
                if theta_diff < -2.0:
                    score += 2
                    reasons.append(f"PE_Decay_Fast({theta_diff:.1f})")
                elif theta_diff > 2.0:
                    score -= 2
                    reasons.append(f"CE_Decay_Fast({theta_diff:.1f})")

            # Gamma Surge: high gamma = big move expected → amplify existing signal
            if gammas:
                avg_gamma = sum(gammas) / len(gammas)
                if avg_gamma > 0.005:  # elevated gamma
                    if score > 0:
                        score += 1
                        reasons.append(f"Gamma_High({avg_gamma:.4f})")
                    elif score < 0:
                        score -= 1
                        reasons.append(f"Gamma_High({avg_gamma:.4f})")

            # Vega Expansion: rising vega = IV expanding → uncertainty
            if vegas:
                avg_vega = sum(vegas) / len(vegas)
                if avg_vega > 15.0:  # high vega environment
                    reasons.append(f"Vega_High({avg_vega:.1f})")

        elif not greeks_available:
            reasons.append("No_Greeks_data")

        # --- PCR from OI (always available as supplementary signal) ---
        if total_ce_oi > 0:
            pcr = total_pe_oi / total_ce_oi
            self.pcr_history.append(pcr)

            if pcr > 1.3:
                score += 1  # High PCR = more put writing = bullish support
                reasons.append(f"PCR_High({pcr:.2f})")
            elif pcr < 0.7:
                score -= 1  # Low PCR = more call writing = bearish resistance
                reasons.append(f"PCR_Low({pcr:.2f})")

        score = max(-10, min(10, score))
        direction = "BULL" if score > 0 else ("BEAR" if score < 0 else "NONE")
        return AgentScore("OptionGreeks", score, direction,
                          ", ".join(reasons) if reasons else "Neutral Greeks")


# ---- Agent 2: Options OI ----

class OptionsOIAgent:
    """Tracks OI buildup at each strike.
    Heavy writing = support/resistance creation.
    Unwinding = breakout imminent."""

    def analyze(self, options_data: Dict, atm_strike: int) -> AgentScore:
        if not options_data or atm_strike == 0:
            return AgentScore("OptionsOI", 0, "NONE", "No data")

        score = 0
        reasons = []

        # Find max OI strikes (support/resistance levels)
        ce_oi_map = {}
        pe_oi_map = {}
        for strike, strike_data in options_data.items():
            ce_oi = strike_data.get("CE", {}).get("oi", 0)
            pe_oi = strike_data.get("PE", {}).get("oi", 0)
            if ce_oi > 0:
                ce_oi_map[strike] = ce_oi
            if pe_oi > 0:
                pe_oi_map[strike] = pe_oi

        if not ce_oi_map or not pe_oi_map:
            return AgentScore("OptionsOI", 0, "NONE", "No OI data")

        max_ce_strike = max(ce_oi_map, key=ce_oi_map.get)
        max_pe_strike = max(pe_oi_map, key=pe_oi_map.get)

        # Max CE OI = resistance (writers don't want price above)
        # Max PE OI = support (writers don't want price below)
        if max_ce_strike > atm_strike:
            reasons.append(f"CE_Wall@{max_ce_strike}")
        if max_pe_strike < atm_strike:
            reasons.append(f"PE_Wall@{max_pe_strike}")

        # Position of ATM relative to max OI strikes
        if max_pe_strike < atm_strike < max_ce_strike:
            # Price between support and resistance — neutral
            range_size = max_ce_strike - max_pe_strike
            position = (atm_strike - max_pe_strike) / range_size if range_size > 0 else 0.5

            if position > 0.7:
                score -= 2  # Near resistance
                reasons.append("Near_CE_Wall")
            elif position < 0.3:
                score += 2  # Near support
                reasons.append("Near_PE_Wall")

        # OI Velocity Recalibration (rate of change in OI history)
        total_ce_oi_now = 0
        total_ce_oi_old = 0
        total_pe_oi_now = 0
        total_pe_oi_old = 0
        
        for strike, strike_data in options_data.items():
            ce_opt = strike_data.get("CE", {})
            pe_opt = strike_data.get("PE", {})
            
            ce_oi_hist = ce_opt.get("oi_history", [])
            if len(ce_oi_hist) >= 20:
                total_ce_oi_now += ce_oi_hist[-1]
                total_ce_oi_old += ce_oi_hist[-20]
                
            pe_oi_hist = pe_opt.get("oi_history", [])
            if len(pe_oi_hist) >= 20:
                total_pe_oi_now += pe_oi_hist[-1]
                total_pe_oi_old += pe_oi_hist[-20]

        total_oi_now = total_ce_oi_now + total_pe_oi_now
        
        if total_oi_now > 0:
            ce_oi_change = total_ce_oi_now - total_ce_oi_old
            pe_oi_change = total_pe_oi_now - total_pe_oi_old
            
            ce_oi_change_pct = (ce_oi_change / total_oi_now) * 100
            pe_oi_change_pct = (pe_oi_change / total_oi_now) * 100
            
            if ce_oi_change_pct > 0.5 and ce_oi_change_pct > pe_oi_change_pct:
                score -= 2
                reasons.append(f"CE_OI_Velocity({ce_oi_change_pct:.2f}%)")
            elif pe_oi_change_pct > 0.5 and pe_oi_change_pct > ce_oi_change_pct:
                score += 2
                reasons.append(f"PE_OI_Velocity({pe_oi_change_pct:.2f}%)")

        score = max(-10, min(10, score))
        direction = "BULL" if score > 0 else ("BEAR" if score < 0 else "NONE")
        return AgentScore("OptionsOI", score, direction,
                          ", ".join(reasons) if reasons else "Neutral OI structure")


# ---- Agent 3: Options Flow ----

class OptionsFlowAgent:
    """Detects aggressive buying/selling in options.
    Uses volume, bid-ask spread, and depth changes."""

    def __init__(self):
        self.ce_vol_history = deque(maxlen=100)  # 5 min at 3s
        self.pe_vol_history = deque(maxlen=100)

    def analyze(self, options_data: Dict, atm_strike: int) -> AgentScore:
        if not options_data or atm_strike == 0:
            return AgentScore("OptionsFlow", 0, "NONE", "No data")

        score = 0
        reasons = []

        # Aggregate volume and spread near ATM (ATM ± 2 strikes)
        atm_range = [atm_strike + i * 100 for i in range(-2, 3)]

        total_ce_vol = 0
        total_pe_vol = 0
        ce_spread_sum = 0
        pe_spread_sum = 0
        count = 0

        for strike in atm_range:
            if strike not in options_data:
                continue
            strike_data = options_data[strike]
            ce = strike_data.get("CE", {})
            pe = strike_data.get("PE", {})

            total_ce_vol += ce.get("vtt", 0)
            total_pe_vol += pe.get("vtt", 0)
            ce_spread_sum += ce.get("spread", 0)
            pe_spread_sum += pe.get("spread", 0)
            count += 1

        self.ce_vol_history.append(total_ce_vol)
        self.pe_vol_history.append(total_pe_vol)

        if len(self.ce_vol_history) < 10:  # 30s warmup at 3s
            return AgentScore("OptionsFlow", 0, "NONE", "Warmup")

        # Volume flow direction
        ce_vols = list(self.ce_vol_history)
        pe_vols = list(self.pe_vol_history)

        ce_vol_delta = ce_vols[-1] - ce_vols[-10] if len(ce_vols) >= 10 else 0
        pe_vol_delta = pe_vols[-1] - pe_vols[-10] if len(pe_vols) >= 10 else 0

        # Heavy CE buying = bullish
        if ce_vol_delta > pe_vol_delta * 1.5 and ce_vol_delta > 0:
            score += 3
            reasons.append(f"CE_Vol_Surge(Δ{ce_vol_delta})")
        # Heavy PE buying = bearish
        elif pe_vol_delta > ce_vol_delta * 1.5 and pe_vol_delta > 0:
            score -= 3
            reasons.append(f"PE_Vol_Surge(Δ{pe_vol_delta})")

        # Spread analysis (wider spread = less liquidity = caution)
        if count > 0:
            avg_ce_spread = ce_spread_sum / count
            avg_pe_spread = pe_spread_sum / count

            # Tight CE spread + wide PE spread = market makers expect upside
            if avg_ce_spread < avg_pe_spread * 0.7 and avg_pe_spread > 0:
                score += 2
                reasons.append("CE_Spread_Tight")
            elif avg_pe_spread < avg_ce_spread * 0.7 and avg_ce_spread > 0:
                score -= 2
                reasons.append("PE_Spread_Tight")

        score = max(-10, min(10, score))
        direction = "BULL" if score > 0 else ("BEAR" if score < 0 else "NONE")
        return AgentScore("OptionsFlow", score, direction,
                          ", ".join(reasons) if reasons else "Neutral flow")


# ---- Agent 4: Options Depth Imbalance ----

class OptionsDepthImbalanceAgent:
    """Uses 30-level bids/asks on ATM +-1 options.
    Sum weighted CE bid depth vs PE bid depth.
    Levels 1-5 (3x weight), 6-15 (2x weight), 16-30 (1x weight).
    If CE bid depth > PE bid depth by >40%, it's bearish (market makers defending calls).
    If PE > CE by >40%, it's bullish. Score range +/- 5."""

    def analyze(self, options_data: Dict, atm_strike: int) -> AgentScore:
        if not options_data or atm_strike == 0:
            return AgentScore("OptionsDepthImbalance", 0, "NONE", "No data")

        score = 0
        reasons = []

        atm_range = [atm_strike - 100, atm_strike, atm_strike + 100]
        
        total_weighted_ce_bid = 0
        total_weighted_pe_bid = 0
        
        def get_weighted_depth(bids_list):
            if not bids_list:
                return 0
            depth = 0
            for i, bid in enumerate(bids_list):
                qty = bid.get('quantity', bid.get('qty', 0)) if isinstance(bid, dict) else 0
                if i < 5:
                    weight = 3
                elif i < 15:
                    weight = 2
                elif i < 30:
                    weight = 1
                else:
                    weight = 0
                depth += qty * weight
            return depth
            
        for strike in atm_range:
            if strike not in options_data:
                continue
            strike_data = options_data[strike]
            ce = strike_data.get("CE", {})
            pe = strike_data.get("PE", {})
            
            ce_bids = ce.get("bids", [])
            pe_bids = pe.get("bids", [])
            
            total_weighted_ce_bid += get_weighted_depth(ce_bids)
            total_weighted_pe_bid += get_weighted_depth(pe_bids)
            
        if total_weighted_ce_bid > 0 and total_weighted_pe_bid > 0:
            if total_weighted_ce_bid > total_weighted_pe_bid * 1.4:
                score -= 5
                reasons.append("CE_Bid_Wall")
            elif total_weighted_pe_bid > total_weighted_ce_bid * 1.4:
                score += 5
                reasons.append("PE_Bid_Wall")
                
        score = max(-5, min(5, score))
        direction = "BULL" if score > 0 else ("BEAR" if score < 0 else "NONE")
        return AgentScore("OptionsDepthImbalance", score, direction,
                          ", ".join(reasons) if reasons else "Neutral depth")


# ---- Group 3 Orchestrator ----

class OptionsAnalyserGroup:
    def __init__(self):
        self.option_greeks = OptionGreeksAgent()
        self.options_oi = OptionsOIAgent()
        self.options_flow = OptionsFlowAgent()
        self.options_depth = OptionsDepthImbalanceAgent()

    def analyze(self, options_data: Dict, atm_strike: int) -> GroupVerdict:
        a1 = self.option_greeks.analyze(options_data, atm_strike)
        a2 = self.options_oi.analyze(options_data, atm_strike)
        a3 = self.options_flow.analyze(options_data, atm_strike)
        a4 = self.options_depth.analyze(options_data, atm_strike)

        combined = a1.score + a2.score + a3.score + a4.score
        combined = max(-35, min(35, combined))
        direction = "BULL" if combined > 0 else ("BEAR" if combined < 0 else "NONE")

        return GroupVerdict("G3_Options", combined, direction, [a1, a2, a3, a4])
