"""
Trade Decision Engine for Nifty 50 Swarm Arbitrage Bot
Collects GroupVerdicts from all 5 swarm groups.
Produces FinalVerdict: BUY_CALL, BUY_PUT, SELL_CALL, SELL_PUT, or NO_TRADE.

Rules:
  - Max 2 active trades (1 BUY + 1 SELL)
  - No 2 BUYs or 2 SELLs at same time
  - BUY entry: Groups 1,2,5 agree + G3 confirms IV not extreme. Score >= 15.
  - SELL entry: Groups 2,3,5 agree + G1 confirms no S/R nearby. Score >= 18.
"""

import logging
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone, time
from typing import Optional, Dict, List

logger = logging.getLogger("SWARM.TradeDecision")


@dataclass
class FinalVerdict:
    action: str          # BUY_CALL, BUY_PUT, SELL_CALL, SELL_PUT, NO_TRADE
    trade_type: str      # "BUY" or "SELL" or "NONE"
    option_type: str     # "CE" or "PE" or "NONE"
    direction: str       # "BULL" or "BEAR" or "NONE"
    confidence: int      # 0-100
    reasoning: str
    group_scores: Dict   # {"G1": x, "G2": y, "G3": z, "G4": w, "G5": v}
    arb_context: str     # From Group 5


class TradeDecisionEngine:
    """Competitive verdict engine. Groups compete for best opportunity."""

    BUY_THRESHOLD = 26    # Combined score needed for BUY entry (calibrated for 2-4 entries/day)
    SELL_THRESHOLD = 29   # Combined score needed for SELL entry (higher bar for writing)
    MAX_DAILY_TRADES = 99999  # Effectively no limit, as requested by user

    def __init__(self):
        self._eval_count = 0
        self._daily_trade_count = 0
        self._last_trade_date = None

    def evaluate(self, g1, g2, g3, g4, g5, g6,
                 has_active_buy: bool, has_active_sell: bool) -> FinalVerdict:
        """
        Args:
            g1-g5: GroupVerdict from each swarm group
            has_active_buy: Whether a BUY position is currently active
            has_active_sell: Whether a SELL position is currently active
        """
        self._eval_count += 1

        # Reset daily trade counter at midnight IST
        IST = timezone(timedelta(hours=5, minutes=30))
        today = datetime.now(IST).date()
        if self._last_trade_date != today:
            self._daily_trade_count = 0
            self._last_trade_date = today

        scores = {
            "G1": g1.combined_score,
            "G2": g2.combined_score,
            "G3": g3.combined_score,
            "G4": g4.combined_score,
            "G5": g5.combined_score,
            "G6": g6.combined_score,
        }

        net = sum(scores.values())
        arb_ctx = getattr(g5, 'arb_detail', '') or ''

        logger.info(f"🧠 Eval #{self._eval_count} | G1:{scores['G1']:+d} G2:{scores['G2']:+d} "
                     f"G3:{scores['G3']:+d} G4:{scores['G4']:+d} G5:{scores['G5']:+d} G6:{scores['G6']:+d} | Net:{net:+d}")

        # Log individual agents
        for gv in [g1, g2, g3, g4, g5, g6]:
            for a in gv.agents:
                logger.debug(f"  {gv.group}.{a.agent}: {a.score:+d} {a.direction} — {a.reason[:60]}")

        # ---- Market blackouts ----
        # G2 (futures) is unreliable in first 5 minutes of trading.
        # Evaluations and score logging continue normally — only trade entry is blocked.
        now_ist = datetime.now(IST).time()
        if now_ist < time(9, 20):
            return self._no_trade(f"Open-bell blackout 09:15→09:20 (entries blocked)", scores, arb_ctx)
        
        # EOD blackout: no entries after 15:20 IST
        if now_ist >= time(15, 20):
            return self._no_trade(f"EOD blackout (entries blocked >= 15:20)", scores, arb_ctx)

        # Determine direction
        if net > 0:
            direction = "BULL"
        elif net < 0:
            direction = "BEAR"
        else:
            return self._no_trade("Net score = 0", scores, arb_ctx)

        # Enforce Swarm Consensus: At least 4 groups must align on the trade direction
        agree_count = sum(1 for g in [g1, g2, g3, g4, g5, g6] if g.direction == direction)
        if agree_count < 4:
            return self._no_trade(f"Consensus blocked: only {agree_count}/6 groups align on {direction}", scores, arb_ctx)

        # ---- Check for BUY opportunity ----
        buy_verdict = self._check_buy(g1, g2, g3, g4, g5, g6, direction, net,
                                       scores, arb_ctx, has_active_buy)

        # ---- Check for SELL opportunity ----
        sell_verdict = self._check_sell(g1, g2, g3, g4, g5, g6, direction, net,
                                        scores, arb_ctx, has_active_sell)

        # If both qualify, pick stronger signal
        if buy_verdict.action != "NO_TRADE" and sell_verdict.action != "NO_TRADE":
            if buy_verdict.confidence >= sell_verdict.confidence:
                logger.info(f"📋 VERDICT: {buy_verdict.action} (BUY wins, conf={buy_verdict.confidence})")
                return buy_verdict
            else:
                logger.info(f"📋 VERDICT: {sell_verdict.action} (SELL wins, conf={sell_verdict.confidence})")
                return sell_verdict

        if buy_verdict.action != "NO_TRADE":
            logger.info(f"📋 VERDICT: {buy_verdict.action} (conf={buy_verdict.confidence})")
            return buy_verdict

        if sell_verdict.action != "NO_TRADE":
            logger.info(f"📋 VERDICT: {sell_verdict.action} (conf={sell_verdict.confidence})")
            return sell_verdict

        return self._no_trade(f"Below thresholds (Net={net})", scores, arb_ctx)

    def _record_trade(self):
        """Increment daily trade counter."""
        self._daily_trade_count += 1
        logger.info(f"📊 Daily trade count: {self._daily_trade_count}/{self.MAX_DAILY_TRADES}")

    def confirm_entry(self):
        """Call AFTER paper_trader.enter_trade() confirms success.
        Increments daily trade counter only when entry is actually executed."""
        self._record_trade()

    def _check_buy(self, g1, g2, g3, g4, g5, g6, direction, net,
                   scores, arb_ctx, has_active) -> FinalVerdict:
        """BUY entry requires G1, G2, G5 aligned + G3 IV check."""
        if has_active:
            return self._no_trade("BUY slot occupied", scores, arb_ctx)

        if self._daily_trade_count >= self.MAX_DAILY_TRADES:
            return self._no_trade(f"Daily cap reached ({self._daily_trade_count})", scores, arb_ctx)

        abs_net = abs(net)
        if abs_net < self.BUY_THRESHOLD:
            return self._no_trade(f"BUY score {abs_net} < {self.BUY_THRESHOLD}", scores, arb_ctx)

        # G1, G2, G5 must agree on direction
        key_groups = [g1, g2, g5]
        if direction == "BULL":
            aligned = all(g.direction == "BULL" for g in key_groups)
        else:
            aligned = all(g.direction == "BEAR" for g in key_groups)

        if not aligned:
            dirs = [g.direction for g in key_groups]
            return self._no_trade(f"BUY: G1/G2/G5 not aligned {dirs}", scores, arb_ctx)

        # G3 check: IV should not be extreme (don't buy expensive options)
        # If G3 is strongly opposing, it means IV is unfavorable for buying
        if direction == "BULL" and g3.combined_score < -5:
            return self._no_trade(f"BUY blocked: IV unfavorable (G3={g3.combined_score})", scores, arb_ctx)
        if direction == "BEAR" and g3.combined_score > 5:
            return self._no_trade(f"BUY blocked: IV unfavorable (G3={g3.combined_score})", scores, arb_ctx)

        # G6 check: Order flow veto
        if direction == "BULL" and g6.combined_score <= -8:
            return self._no_trade(f"BUY blocked: G6 strong bear order flow (G6={g6.combined_score})", scores, arb_ctx)
        if direction == "BEAR" and g6.combined_score >= 8:
            return self._no_trade(f"BUY blocked: G6 strong bull order flow (G6={g6.combined_score})", scores, arb_ctx)

        # Construct BUY verdict
        if direction == "BULL":
            action = "BUY_CALL"
            opt_type = "CE"
        else:
            action = "BUY_PUT"
            opt_type = "PE"

        confidence = min(100, int(abs_net * 2))
        reasoning = (f"{action}: G1={scores['G1']:+d} G2={scores['G2']:+d} G5={scores['G5']:+d} "
                     f"(Net={net:+d}, IV_OK={g3.combined_score:+d})")

        # NOTE: _record_trade NOT called here. Called via confirm_entry()
        # after paper_trader.enter_trade() confirms success.
        return FinalVerdict(action, "BUY", opt_type, direction, confidence,
                            reasoning, scores, arb_ctx)

    def _check_sell(self, g1, g2, g3, g4, g5, g6, direction, net,
                    scores, arb_ctx, has_active) -> FinalVerdict:
        """SELL entry requires G2, G3, G5 aligned + G1 no S/R nearby."""
        if has_active:
            return self._no_trade("SELL slot occupied", scores, arb_ctx)

        if self._daily_trade_count >= self.MAX_DAILY_TRADES:
            return self._no_trade(f"Daily cap reached ({self._daily_trade_count})", scores, arb_ctx)

        abs_net = abs(net)
        if abs_net < self.SELL_THRESHOLD:
            return self._no_trade(f"SELL score {abs_net} < {self.SELL_THRESHOLD}", scores, arb_ctx)

        # G2, G3, G5 must agree on direction
        key_groups = [g2, g3, g5]
        if direction == "BULL":
            aligned = all(g.direction == "BULL" for g in key_groups)
        else:
            aligned = all(g.direction == "BEAR" for g in key_groups)

        if not aligned:
            dirs = [g.direction for g in key_groups]
            return self._no_trade(f"SELL: G2/G3/G5 not aligned {dirs}", scores, arb_ctx)

        # G1 check: no major S/R nearby (Fibonacci agent)
        fibo_agent = next((a for a in g1.agents if a.agent == "FibonacciLevel"), None)
        if fibo_agent and abs(fibo_agent.score) >= 4:
            # Strong S/R nearby — risky for selling
            return self._no_trade(f"SELL blocked: S/R nearby (Fibo={fibo_agent.score})", scores, arb_ctx)

        # G6 check: Order flow veto
        if direction == "BULL" and g6.combined_score <= -8:
            return self._no_trade(f"SELL blocked: G6 strong bear order flow (G6={g6.combined_score})", scores, arb_ctx)
        if direction == "BEAR" and g6.combined_score >= 8:
            return self._no_trade(f"SELL blocked: G6 strong bull order flow (G6={g6.combined_score})", scores, arb_ctx)

        # Construct SELL verdict
        # For SELL: Bullish signal → sell PE (put writing), Bearish → sell CE (call writing)
        if direction == "BULL":
            action = "SELL_PUT"
            opt_type = "PE"
        else:
            action = "SELL_CALL"
            opt_type = "CE"

        confidence = min(100, int(abs_net * 1.8))
        reasoning = (f"{action}: G2={scores['G2']:+d} G3={scores['G3']:+d} G5={scores['G5']:+d} "
                     f"(Net={net:+d}, Fibo_OK)")

        # NOTE: _record_trade NOT called here. Called via confirm_entry()
        # after paper_trader.enter_trade() confirms success.
        return FinalVerdict(action, "SELL", opt_type, direction, confidence,
                            reasoning, scores, arb_ctx)

    def _no_trade(self, reason, scores, arb_ctx) -> FinalVerdict:
        logger.debug(f"  NO_TRADE: {reason}")
        return FinalVerdict("NO_TRADE", "NONE", "NONE", "NONE", 0,
                            reason, scores, arb_ctx)
