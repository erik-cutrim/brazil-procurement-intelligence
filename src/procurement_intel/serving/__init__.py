"""Serving (Stage 5): Gold marts published into PostgreSQL for the API.

A publication builds a complete new schema next to the live one, checks it, and swaps the
two in one transaction (ADR 0009). The API only ever reads ``serving`` and ``ops``.
"""

SERVING_SCHEMA = "serving"
