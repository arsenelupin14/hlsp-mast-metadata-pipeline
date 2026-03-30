from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

from astroquery.mast import Observations
import pandas as pd

from .utils import chunked, iso_now, stable_json_hash


@dataclass(frozen=True)
class ObservationPage:
    page_number: int
    row_count: int
    request_timestamp: str
    request_fingerprint: str
    records: list[dict[str, Any]]


@dataclass(frozen=True)
class ProductBatch:
    batch_number: int
    row_count: int
    request_timestamp: str
    request_fingerprint: str
    obsids: list[Any]
    records: list[dict[str, Any]]


class MastMetadataClient:
    """Thin wrapper around astroquery.mast with page/batch metadata attached."""

    def fetch_observation_pages(
        self,
        *,
        criteria: dict[str, Any],
        page_size: int,
        max_pages: int | None,
    ) -> tuple[int | None, list[ObservationPage]]:
        total_count = self._try_count(criteria)
        pages: list[ObservationPage] = []
        page_number = 1

        while True:
            request_timestamp = iso_now()
            request_fingerprint = stable_json_hash(
                {
                    "operation": "query_criteria",
                    "criteria": criteria,
                    "page_number": page_number,
                    "page_size": page_size,
                }
            )
            table = Observations.query_criteria(page=page_number, pagesize=page_size, **criteria)
            records = self._table_to_records(table)
            pages.append(
                ObservationPage(
                    page_number=page_number,
                    row_count=len(records),
                    request_timestamp=request_timestamp,
                    request_fingerprint=request_fingerprint,
                    records=records,
                )
            )

            if not records or len(records) < page_size:
                break
            if max_pages is not None and page_number >= max_pages:
                break
            page_number += 1

        return total_count, pages

    def fetch_products(
        self,
        *,
        obsids: Iterable[Any],
        product_batch_size: int,
    ) -> list[ProductBatch]:
        batches: list[ProductBatch] = []

        for batch_number, obsid_batch in enumerate(chunked(obsids, product_batch_size), start=1):
            obsid_batch_strings = [str(obsid) for obsid in obsid_batch]
            request_timestamp = iso_now()
            request_fingerprint = stable_json_hash(
                {
                    "operation": "get_product_list",
                    "obsids": obsid_batch_strings,
                    "product_batch_size": product_batch_size,
                    "batch_number": batch_number,
                }
            )
            table = Observations.get_product_list(obsid_batch_strings)
            records = self._table_to_records(table)
            batches.append(
                ProductBatch(
                    batch_number=batch_number,
                    row_count=len(records),
                    request_timestamp=request_timestamp,
                    request_fingerprint=request_fingerprint,
                    obsids=obsid_batch_strings,
                    records=records,
                )
            )

        return batches

    @staticmethod
    def _try_count(criteria: dict[str, Any]) -> int | None:
        counter = getattr(Observations, "query_criteria_count", None)
        if counter is None:
            return None
        return int(counter(**criteria))

    @staticmethod
    def _table_to_records(table: Any) -> list[dict[str, Any]]:
        if table is None:
            return []
        if hasattr(table, "filled"):
            table = table.filled(None)
        if len(table) == 0:
            columns = getattr(table, "colnames", [])
            return pd.DataFrame(columns=columns).to_dict(orient="records")
        frame = table.to_pandas()
        frame = frame.where(pd.notnull(frame), None)
        return frame.to_dict(orient="records")
