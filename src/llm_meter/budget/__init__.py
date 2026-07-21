"""Budget enforcement that survives Redis being down (ADR 0003)."""

from llm_meter.budget.degrading import DegradingBudgetGate

__all__ = ["DegradingBudgetGate"]
