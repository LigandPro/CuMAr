"""Source membership and primary-source assignment."""

from __future__ import annotations


def choose_primary_source(
    source_membership: tuple[str, ...],
    priority: tuple[str, ...],
) -> str:
    """Choose a primary source from source membership using priority order."""

    if not source_membership:
        raise ValueError("source_membership must not be empty")

    source_by_key = {source.lower(): source for source in source_membership}
    for priority_source in priority:
        matched_source = source_by_key.get(priority_source.lower())
        if matched_source is not None:
            return matched_source
    return source_membership[0]
