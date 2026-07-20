"""The append-only ledger over PostgreSQL. The source of truth for money."""

from llm_meter.ledger.repository import PostgresLedger

__all__ = ["PostgresLedger"]
