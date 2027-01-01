"""
A table without a schema adopts the schema of its first append (#84; split out of
transaction.py for the 500-line file cap).
"""

import copy
import json
from typing import Any, Callable, Set

from .data_structures import Schema, TableMetadata


def schema_signature(schema: Schema, ids: bool = False) -> Set[Any]:
    """Comparable signature of a schema's fields (name, type, required), with `ids` also
    the field ids, by which Iceberg finds the columns and their bounds in a data file."""
    sig = set()
    for f in schema.fields:
        f_type = f.get("type")
        type_key = json.dumps(f_type, sort_keys=True) if isinstance(f_type, (dict, list)) else f_type
        field_id = int(f["id"]) if ids else None
        sig.add((field_id, f.get("name"), type_key, bool(f.get("required", False))))
    return sig


def with_adopted_schema(base: TableMetadata, schema: Schema) -> TableMetadata:
    """A view of `base` carrying `schema` as its current schema - used for the
    manifest headers of this commit; the OCC fields are untouched so the commit
    still validates against the real base."""
    view = copy.deepcopy(base)
    adopt_schema_mutator(schema)(view)
    return view


def adopt_schema_mutator(schema: Schema) -> Callable[[TableMetadata], None]:
    from .metadata_serde import (
        NAME_MAPPING_PROPERTY,
        check_iceberg_representable,
        name_mapping_json,
    )

    check_iceberg_representable(schema)

    def mutator(metadata: TableMetadata) -> None:
        current = next((s for s in metadata.schemas if s.schema_id == metadata.current_schema_id), None)
        if current is not None and current.fields:
            # Another writer persisted a schema between our append and this commit.
            # Identical is fine (nothing to adopt); different means the file we just
            # wrote does not match the table, so fail before the commit point rather
            # than commit a file every later scan would choke on.
            if schema_signature(current, ids=True) != schema_signature(schema, ids=True):
                raise ValueError(
                    "Another writer persisted a different schema for this table while this "
                    f"transaction was in flight. Table fields: {[(f.get('id'), f.get('name')) for f in current.fields]}; "
                    f"this append wrote: {[(f.get('id'), f.get('name')) for f in schema.fields]}. Nothing was committed."
                )
            return
        metadata.schemas = [s for s in metadata.schemas if s.fields] + [schema]
        metadata.current_schema_id = schema.schema_id
        metadata.last_column_id = max(metadata.last_column_id, max((int(f["id"]) for f in schema.fields), default=0))
        metadata.properties[NAME_MAPPING_PROPERTY] = name_mapping_json(schema)

    return mutator
