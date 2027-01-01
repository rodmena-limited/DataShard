"""
The queued operations of a transaction, sorted for the commit (split out of transaction.py
for the 500-line file cap).
"""

from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, List, Optional, Set

from .data_structures import DataFile, ManifestFile


@dataclass
class Plan:
    append_files: List[DataFile] = field(default_factory=list)
    deleted_paths: Set[str] = field(default_factory=set)
    expire_cutoff: Optional[int] = None
    retain_last: Optional[int] = None
    properties: Dict[str, Optional[str]] = field(default_factory=dict)
    compact: bool = False
    replace: bool = False


def plan_operations(operations: Iterable[Dict[str, Any]]) -> Plan:
    plan = Plan()
    for operation in operations:
        kind = operation["type"]
        if kind == "append_files":
            plan.append_files.extend(operation["files"])
        elif kind == "delete_files":
            plan.deleted_paths.update(operation["file_paths"])
        elif kind == "expire_snapshots":
            cutoff = operation.get("older_than_ms")
            if cutoff is not None:
                cutoff = int(cutoff)
                plan.expire_cutoff = cutoff if plan.expire_cutoff is None else max(plan.expire_cutoff, cutoff)
            keep = operation.get("retain_last")
            if keep is not None:
                plan.retain_last = int(keep) if plan.retain_last is None else min(plan.retain_last, int(keep))
        elif kind == "set_properties":
            plan.properties.update(operation["properties"])
        elif kind == "compact_manifests":
            plan.compact = True
        elif kind == "mark_replace":
            plan.replace = True
        else:
            raise RuntimeError(f"Unknown queued operation type {kind!r}")
    return plan


def groups_to_merge(manifests: List[ManifestFile], small: int) -> List[List[ManifestFile]]:
    """`manifests` in their order, with neighbours below `small` bytes in one group."""
    groups: List[List[ManifestFile]] = []
    for manifest in manifests:
        if groups and max(manifest.manifest_length, groups[-1][-1].manifest_length) < small:
            groups[-1].append(manifest)
        else:
            groups.append([manifest])
    return groups
