"""Alembic environment: plain SQL migrations of the ``ops`` schema and database setup.

The serving tables are not migrated: every publication creates them from the Gold contract
(ADR 0009). The URL comes from ``ServingSettings`` through ``config.attributes``.
"""

from alembic import context
from sqlalchemy import create_engine

url = context.config.attributes["url"]
engine = create_engine(url, future=True)
with engine.connect() as connection:
    context.configure(connection=connection, version_table_schema="ops")
    with context.begin_transaction():
        connection.exec_driver_sql("CREATE SCHEMA IF NOT EXISTS ops")
        context.run_migrations()
engine.dispose()
