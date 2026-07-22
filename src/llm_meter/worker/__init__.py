"""The background half of the gateway: drain the outbox, reconcile the counters, sweep.

Run as a process with `python -m llm_meter.worker`. Every piece here is also usable on its
own (`drain_once`, `tick`, `run_once`), which is how the tests drive it: a background loop
that can only be tested by starting it and waiting is a background loop nobody tests.
"""

from llm_meter.worker.outbox_worker import OutboxWorker
from llm_meter.worker.ports import BudgetReconcilePort, BudgetSettlePort
from llm_meter.worker.reconciler import Reconciler, ReconcileReport, TenantDrift
from llm_meter.worker.retention import OutboxRetention

__all__ = [
    "BudgetReconcilePort",
    "BudgetSettlePort",
    "OutboxRetention",
    "OutboxWorker",
    "ReconcileReport",
    "Reconciler",
    "TenantDrift",
]
