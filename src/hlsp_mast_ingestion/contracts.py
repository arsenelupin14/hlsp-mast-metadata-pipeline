from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class EntityContract:
    name: str
    natural_keys: tuple[str, ...]
    business_keys: tuple[str, ...]
    required_columns: tuple[str, ...]


COLLECTIONS_CONTRACT = EntityContract(
    name="collections",
    natural_keys=("source_system", "collection_code"),
    business_keys=("source_system", "collection_code"),
    required_columns=(
        "source_system",
        "collection_code",
        "collection_name",
        "collection_type",
        "active_flag",
        "first_seen_at",
        "last_seen_at",
    ),
)

OBSERVATIONS_CONTRACT = EntityContract(
    name="observations",
    natural_keys=("snapshot_date", "source_system", "obsid"),
    business_keys=("source_system", "obsid"),
    required_columns=(
        "snapshot_date",
        "source_system",
        "collection_code",
        "obsid",
        "obs_id",
        "obs_collection",
        "project",
        "instrument_name",
        "target_name",
        "s_ra",
        "s_dec",
        "t_min",
        "t_max",
        "calib_level",
        "dataproduct_type",
        "data_rights",
        "record_hash",
        "valid_from",
        "valid_to",
        "is_latest",
    ),
)

PRODUCTS_CONTRACT = EntityContract(
    name="products",
    natural_keys=("snapshot_date", "source_system", "obsid", "dataURI"),
    business_keys=("source_system", "obsid", "dataURI"),
    required_columns=(
        "snapshot_date",
        "source_system",
        "collection_code",
        "obsid",
        "product_filename",
        "productType",
        "dataURI",
        "size_bytes",
        "extension",
        "download_status",
        "storage_path",
        "record_hash",
        "valid_from",
        "valid_to",
        "is_latest",
    ),
)
