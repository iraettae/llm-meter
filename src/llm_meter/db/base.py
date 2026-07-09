"""Declarative base with a naming convention.

The convention matters for one operational reason: constraint names appear in migrations
and in production error messages. Auto-generated names differ between runs and between
SQLAlchemy versions; named ones let a future migration drop exactly the constraint it
means, and let an on-call human grep an IntegrityError for the table it came from.
"""

from sqlalchemy import MetaData
from sqlalchemy.orm import DeclarativeBase

NAMING_CONVENTION = {
    "ix": "ix_%(column_0_label)s",
    "uq": "uq_%(table_name)s_%(column_0_name)s",
    "ck": "ck_%(table_name)s_%(constraint_name)s",
    "fk": "fk_%(table_name)s_%(column_0_name)s_%(referred_table_name)s",
    "pk": "pk_%(table_name)s",
}


class Base(DeclarativeBase):
    metadata = MetaData(naming_convention=NAMING_CONVENTION)
