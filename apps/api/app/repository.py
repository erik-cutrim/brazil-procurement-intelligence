"""Read-only queries over the published ``serving`` and ``ops`` schemas.

Every statement is parameterised; connections are read-only with a statement timeout (see
``db.create_pool``). Rows come back as dictionaries for the response models.
"""

from decimal import Decimal
from typing import Any

from psycopg import sql
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from procurement_intel.search.query import Filters, Hit, Mode, search

type Row = dict[str, Any]

PROCUREMENT_SUMMARY = """
p.procurement_id, p.pncp_control_number, p.object_description, p.buyer_id,
p.buyer_entity_name, p.buyer_unit_name, p.uf, p.municipality_name, p.modality_name, p.status,
p.publication_date, p.estimated_total_value, p.awarded_total_value, p.items_count,
p.suppliers_count, p.signals_count, p.max_signal_severity, p.portal_url, p.source_system
"""


def _plain(row: Row) -> Row:
    """Exact decimals become floats for JSON (display values; Gold keeps the exact ones)."""
    return {k: float(v) if isinstance(v, Decimal) else v for k, v in row.items()}


class NotPublishedError(Exception):
    """No publication exists yet: there is no data to serve."""


class Repository:
    def __init__(self, pool: ConnectionPool) -> None:
        self.pool = pool

    def _all(self, statement: str | sql.Composed, params: Any = None) -> list[Row]:
        with self.pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            cur.execute(statement, params)
            return [_plain(row) for row in cur.fetchall()]

    def _one(self, statement: str | sql.Composed, params: Any = None) -> Row | None:
        rows = self._all(statement, params)
        return rows[0] if rows else None

    # ------------------------------------------------------------------ status
    def publication(self) -> Row:
        row = self._one(
            "SELECT publication_id, gold_run_id, silver_run_id, gold_version, kind, "
            "finished_at AS published_at, row_counts, embedding_model "
            "FROM ops.publication WHERE status = 'published' "
            "ORDER BY publication_id DESC LIMIT 1"
        )
        if row is None:
            raise NotPublishedError
        return row

    def coverage(self) -> Row:
        return (
            self._one(
                "SELECT min(publication_date) AS first_publication, "
                "max(publication_date) AS last_publication, count(*) AS procurements, "
                "count(DISTINCT buyer_id) AS buyers FROM serving.procurement"
            )
            or {}
        )

    # ------------------------------------------------------------------ search
    def search(
        self,
        text: str,
        *,
        mode: Mode,
        vector: Any,
        filters: Filters,
        limit: int,
    ) -> list[tuple[Hit, Row]]:
        with self.pool.connection() as conn:
            hits = search(conn, text, mode=mode, query_vector=vector, filters=filters, limit=limit)
        if not hits:
            return []
        rows = {
            r["procurement_id"]: r
            for r in self._all(
                f"SELECT {PROCUREMENT_SUMMARY} FROM serving.procurement AS p "  # noqa: S608
                "WHERE p.procurement_id = ANY(%s)",
                ([h.document_id for h in hits],),
            )
        }
        return [(hit, rows[hit.document_id]) for hit in hits if hit.document_id in rows]

    def browse(self, filters: Filters, *, limit: int, offset: int) -> list[Row]:
        where, params = filters.clause()
        statement = sql.SQL(
            "SELECT " + PROCUREMENT_SUMMARY + " FROM serving.procurement AS p WHERE {} "  # noqa: S608
            "ORDER BY p.publication_at DESC NULLS LAST, p.procurement_id "
            "LIMIT %(limit)s OFFSET %(offset)s"
        ).format(where)
        return self._all(statement, {**params, "limit": limit, "offset": offset})

    def facets(self) -> Row:
        return {
            "ufs": [
                r["uf"]
                for r in self._all(
                    "SELECT DISTINCT uf FROM serving.procurement WHERE uf IS NOT NULL ORDER BY uf"
                )
            ],
            "modalities": [
                r["modality_name"]
                for r in self._all(
                    "SELECT modality_name, count(*) AS n FROM serving.procurement "
                    "WHERE modality_name IS NOT NULL GROUP BY 1 ORDER BY n DESC"
                )
            ],
        }

    # ------------------------------------------------------------------ detail
    def procurement(self, procurement_id: str) -> Row | None:
        return self._one(
            "SELECT * FROM serving.procurement WHERE procurement_id = %s", (procurement_id,)
        )

    def items(self, procurement_id: str) -> list[Row]:
        return self._all(
            "SELECT * FROM serving.procurement_item WHERE procurement_id = %s "
            "ORDER BY source_item_number NULLS LAST, item_id",
            (procurement_id,),
        )

    def awards(self, procurement_id: str) -> list[Row]:
        return self._all(
            "SELECT a.*, s.name AS supplier_name, s.cnpj AS supplier_cnpj, "
            "pp.ratio_to_median, pp.median_unit_price, pp.comparables, pp.price_group_id "
            "FROM serving.award AS a "
            "LEFT JOIN serving.supplier AS s ON s.supplier_id = a.supplier_id "
            "LEFT JOIN serving.award_price_position AS pp ON pp.award_id = a.award_id "
            "WHERE a.procurement_id = %s ORDER BY a.source_item_number NULLS LAST, a.award_id",
            (procurement_id,),
        )

    def contracts(self, procurement_id: str) -> list[Row]:
        return self._all(
            "SELECT * FROM serving.contract WHERE procurement_id = %s "
            "ORDER BY signed_at NULLS LAST, contract_id",
            (procurement_id,),
        )

    def signals_for(self, column: str, value: str) -> list[Row]:
        if column not in {"procurement_id", "supplier_id", "buyer_id"}:
            raise ValueError(column)
        return self._all(
            f"SELECT * FROM serving.signal WHERE {column} = %s "  # noqa: S608 - fixed column
            "ORDER BY CASE severity WHEN 'high' THEN 0 WHEN 'medium' THEN 1 ELSE 2 END, "
            "observed_on DESC NULLS LAST, signal_id",
            (value,),
        )

    def provenance(self, canonical_ids: list[str]) -> list[Row]:
        return self._all(
            "SELECT entity_type, canonical_id, source_system, source_entity, source_key, "
            "endpoint_family_or_file, raw_sha256, fetched_at, source_run_id, access_method "
            "FROM serving.source_provenance WHERE canonical_id = ANY(%s) "
            "ORDER BY entity_type, source_system, source_entity, source_key",
            (canonical_ids,),
        )

    def supplier(self, supplier_id: str) -> Row | None:
        return self._one("SELECT * FROM serving.supplier WHERE supplier_id = %s", (supplier_id,))

    def supplier_activity(self, supplier_id: str, limit: int) -> tuple[Row, list[Row]]:
        totals = (
            self._one(
                "SELECT count(*) AS awards, count(DISTINCT procurement_id) AS procurements, "
                "count(DISTINCT buyer_id) AS buyers, sum(awarded_total_price) AS awarded_total "
                "FROM serving.award WHERE supplier_id = %s",
                (supplier_id,),
            )
            or {}
        )
        recent = self._all(
            f"SELECT {PROCUREMENT_SUMMARY} FROM serving.procurement AS p "  # noqa: S608
            "WHERE p.procurement_id IN "
            "(SELECT procurement_id FROM serving.award WHERE supplier_id = %s) "
            "ORDER BY p.publication_at DESC NULLS LAST LIMIT %s",
            (supplier_id, limit),
        )
        return totals, recent

    def buyer(self, buyer_id: str) -> Row | None:
        return self._one("SELECT * FROM serving.buyer WHERE buyer_id = %s", (buyer_id,))

    def buyer_activity(self, buyer_id: str, limit: int) -> tuple[Row, list[Row], list[Row]]:
        totals = (
            self._one(
                "SELECT count(*) AS procurements, sum(estimated_total_value) AS estimated_total, "
                "sum(awarded_total_value) AS awarded_total, sum(signals_count) AS signals "
                "FROM serving.procurement WHERE buyer_id = %s",
                (buyer_id,),
            )
            or {}
        )
        suppliers = self._all(
            "SELECT s.supplier_id, s.name, s.cnpj, count(*) AS awards, "
            "sum(a.awarded_total_price) AS awarded_total "
            "FROM serving.award AS a JOIN serving.supplier AS s USING (supplier_id) "
            "WHERE a.buyer_id = %s GROUP BY 1, 2, 3 "
            "ORDER BY awarded_total DESC NULLS LAST LIMIT 10",
            (buyer_id,),
        )
        recent = self._all(
            f"SELECT {PROCUREMENT_SUMMARY} FROM serving.procurement AS p "  # noqa: S608
            "WHERE p.buyer_id = %s ORDER BY p.publication_at DESC NULLS LAST LIMIT %s",
            (buyer_id, limit),
        )
        return totals, suppliers, recent

    # ------------------------------------------------------------------ lists
    def signals(
        self, *, signal_type: str | None, severity: str | None, limit: int, offset: int
    ) -> list[Row]:
        return self._all(
            "SELECT s.*, p.object_description, p.buyer_entity_name, p.uf, "
            "sup.name AS supplier_name "
            "FROM serving.signal AS s "
            "LEFT JOIN serving.procurement AS p ON p.procurement_id = s.procurement_id "
            "LEFT JOIN serving.supplier AS sup ON sup.supplier_id = s.supplier_id "
            "WHERE (%(type)s::text IS NULL OR s.signal_type = %(type)s) "
            "AND (%(severity)s::text IS NULL OR s.severity = %(severity)s) "
            "ORDER BY CASE s.severity WHEN 'high' THEN 0 WHEN 'medium' THEN 1 ELSE 2 END, "
            "s.metric_value DESC NULLS LAST, s.signal_id LIMIT %(limit)s OFFSET %(offset)s",
            {"type": signal_type, "severity": severity, "limit": limit, "offset": offset},
        )

    def price_group(self, price_group_id: str) -> tuple[Row | None, list[Row]]:
        group = self._one(
            "SELECT * FROM serving.price_reference WHERE price_group_id = %s", (price_group_id,)
        )
        awards = self._all(
            "SELECT pp.award_id, pp.unit_price, pp.ratio_to_median, pp.robust_z, "
            "a.procurement_id, a.award_date, a.item_description, s.name AS supplier_name, "
            "p.buyer_entity_name, p.uf "
            "FROM serving.award_price_position AS pp "
            "JOIN serving.award AS a USING (award_id) "
            "LEFT JOIN serving.supplier AS s ON s.supplier_id = a.supplier_id "
            "LEFT JOIN serving.procurement AS p ON p.procurement_id = a.procurement_id "
            "WHERE pp.price_group_id = %s ORDER BY pp.unit_price",
            (price_group_id,),
        )
        return group, awards

    # ------------------------------------------------------------------ overview
    def overview(self) -> Row:
        totals = (
            self._one(
                "SELECT count(*) AS procurements, sum(estimated_total_value) AS estimated_total, "
                "sum(awarded_total_value) AS awarded_total, count(DISTINCT buyer_id) AS buyers "
                "FROM serving.procurement"
            )
            or {}
        )
        totals["suppliers"] = (self._one("SELECT count(*) AS n FROM serving.supplier") or {}).get(
            "n", 0
        )
        return {
            "totals": totals,
            "signals_by_type": self._all(
                "SELECT signal_type, severity, count(*) AS count FROM serving.signal "
                "GROUP BY 1, 2 ORDER BY 1, 2"
            ),
            "monthly": self._all(
                "SELECT month, sum(procurements) AS procurements, "
                "sum(estimated_total) AS estimated_total, sum(awarded_total) AS awarded_total "
                "FROM serving.monthly_summary GROUP BY month ORDER BY month"
            ),
            "by_modality": self._all(
                "SELECT modality_name, count(*) AS procurements, "
                "sum(estimated_total_value) AS estimated_total FROM serving.procurement "
                "GROUP BY 1 ORDER BY procurements DESC LIMIT 12"
            ),
            "by_uf": self._all(
                "SELECT uf, count(*) AS procurements, "
                "sum(estimated_total_value) AS estimated_total FROM serving.procurement "
                "WHERE uf IS NOT NULL GROUP BY 1 ORDER BY procurements DESC"
            ),
        }
