from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
import time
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


@dataclass(frozen=True)
class RequestMetric:
    operation: str
    request_timestamp: str
    request_fingerprint: str
    duration_seconds: float
    attempt_count: int
    retry_count: int
    success: bool
    row_count: int | None = None
    total_count: int | None = None
    page_number: int | None = None
    batch_number: int | None = None
    obsid_count: int | None = None


@dataclass(frozen=True)
class RequestFailure:
    operation: str
    request_timestamp: str
    request_fingerprint: str
    attempt_count: int
    error_type: str
    error_message: str
    page_number: int | None = None
    batch_number: int | None = None
    obsid_count: int | None = None


@dataclass(frozen=True)
class ObservationFetchResult:
    total_count: int | None
    pages: list[ObservationPage]
    request_metrics: list[RequestMetric]
    failures: list[RequestFailure]


@dataclass(frozen=True)
class ProductFetchResult:
    batches: list[ProductBatch]
    request_metrics: list[RequestMetric]
    failures: list[RequestFailure]


class MastMetadataClient:
    """Thin wrapper around astroquery.mast with page/batch metadata attached."""

    def __init__(self, *, retry_attempts: int = 3, retry_backoff_seconds: int = 2) -> None:
        self.retry_attempts = max(1, retry_attempts)
        self.retry_backoff_seconds = max(0, retry_backoff_seconds)

    def fetch_observation_pages(
        self,
        *,
        criteria: dict[str, Any],
        page_size: int,
        max_pages: int | None,
        include_count: bool = True,
    ) -> ObservationFetchResult:
        request_metrics: list[RequestMetric] = []
        failures: list[RequestFailure] = []
        total_count: int | None = None
        if include_count:
            total_count, count_metric, count_failure = self._try_count(criteria)
            if count_metric is not None:
                request_metrics.append(count_metric)
            if count_failure is not None:
                failures.append(count_failure)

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
            table, metric, failure = self._execute_with_retry(
                operation="query_criteria",
                request_timestamp=request_timestamp,
                request_fingerprint=request_fingerprint,
                page_number=page_number,
                func=lambda: Observations.query_criteria(
                    page=page_number,
                    pagesize=page_size,
                    **criteria,
                ),
            )
            if metric is not None:
                request_metrics.append(metric)
            if failure is not None:
                failures.append(failure)
                break

            records = self._table_to_records(table)
            request_metrics[-1] = RequestMetric(
                **{
                    **request_metrics[-1].__dict__,
                    "row_count": len(records),
                }
            )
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

        return ObservationFetchResult(
            total_count=total_count,
            pages=pages,
            request_metrics=request_metrics,
            failures=failures,
        )

    def fetch_products(
        self,
        *,
        obsids: Iterable[Any],
        product_batch_size: int,
    ) -> ProductFetchResult:
        batches: list[ProductBatch] = []
        request_metrics: list[RequestMetric] = []
        failures: list[RequestFailure] = []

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
            table, metric, failure = self._execute_with_retry(
                operation="get_product_list",
                request_timestamp=request_timestamp,
                request_fingerprint=request_fingerprint,
                batch_number=batch_number,
                obsid_count=len(obsid_batch_strings),
                func=lambda: Observations.get_product_list(obsid_batch_strings),
            )
            if metric is not None:
                request_metrics.append(metric)
            if failure is not None:
                failures.append(failure)
                continue

            records = self._table_to_records(table)
            request_metrics[-1] = RequestMetric(
                **{
                    **request_metrics[-1].__dict__,
                    "row_count": len(records),
                }
            )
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

        return ProductFetchResult(
            batches=batches,
            request_metrics=request_metrics,
            failures=failures,
        )

    def _try_count(
        self,
        criteria: dict[str, Any],
    ) -> tuple[int | None, RequestMetric | None, RequestFailure | None]:
        counter = getattr(Observations, "query_criteria_count", None)
        if counter is None:
            return None, None, None

        request_timestamp = iso_now()
        request_fingerprint = stable_json_hash(
            {
                "operation": "query_criteria_count",
                "criteria": criteria,
            }
        )
        value, metric, failure = self._execute_with_retry(
            operation="query_criteria_count",
            request_timestamp=request_timestamp,
            request_fingerprint=request_fingerprint,
            func=lambda: int(counter(**criteria)),
        )
        if metric is not None and value is not None:
            metric = RequestMetric(
                **{
                    **metric.__dict__,
                    "total_count": int(value),
                }
            )
        return value, metric, failure

    def _execute_with_retry(
        self,
        *,
        operation: str,
        request_timestamp: str,
        request_fingerprint: str,
        func: Any,
        page_number: int | None = None,
        batch_number: int | None = None,
        obsid_count: int | None = None,
    ) -> tuple[Any | None, RequestMetric | None, RequestFailure | None]:
        for attempt_count in range(1, self.retry_attempts + 1):
            started = time.monotonic()
            try:
                value = func()
                duration_seconds = round(time.monotonic() - started, 6)
                return (
                    value,
                    RequestMetric(
                        operation=operation,
                        request_timestamp=request_timestamp,
                        request_fingerprint=request_fingerprint,
                        duration_seconds=duration_seconds,
                        attempt_count=attempt_count,
                        retry_count=attempt_count - 1,
                        success=True,
                        page_number=page_number,
                        batch_number=batch_number,
                        obsid_count=obsid_count,
                    ),
                    None,
                )
            except Exception as exc:
                duration_seconds = round(time.monotonic() - started, 6)
                if attempt_count >= self.retry_attempts:
                    return (
                        None,
                        None,
                        RequestFailure(
                            operation=operation,
                            request_timestamp=request_timestamp,
                            request_fingerprint=request_fingerprint,
                            attempt_count=attempt_count,
                            error_type=type(exc).__name__,
                            error_message=str(exc),
                            page_number=page_number,
                            batch_number=batch_number,
                            obsid_count=obsid_count,
                        ),
                    )
                if self.retry_backoff_seconds > 0:
                    time.sleep(self.retry_backoff_seconds)

        return None, None, None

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
