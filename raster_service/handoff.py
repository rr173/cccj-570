"""Compatibility / convenience entry point for the paired handoff service.

The implementation lives in :mod:`raster_service.pair`; this module re-exports
the main types under names that read naturally as a "handoff" API::

    from raster_service.handoff import HandoffService, open_handoff_pair

    pair = open_handoff_pair(source_dir=".../pending.zarr",
                             target_dir=".../official.zarr",
                             state_dir=".../state")
    receipt = pair.handoff(order_id="O-1", source_rect=[r0, c0, r1, c1],
                           target_start=[tr, tc])
"""

from __future__ import annotations

from .pair import (
    PairConfig as HandoffConfig,
    PairError as HandoffError,
    PairService as HandoffService,
    PairService,
    TargetConflict,
    NoTransferablePoints,
    OrderParamMismatch,
    RectangleOutOfBounds,
    SnapshotNotFound,
    SnapshotReleased,
    open_pair as open_handoff_pair,
)

#: A pair manages exactly two sheets: the pending handover sheet and the
#: official sheet.  ``HandoffPair`` is the most domain-direct alias.
HandoffPair = PairService

__all__ = [
    "HandoffService",
    "HandoffConfig",
    "HandoffError",
    "HandoffPair",
    "open_handoff_pair",
    "PairService",
    "TargetConflict",
    "NoTransferablePoints",
    "OrderParamMismatch",
    "RectangleOutOfBounds",
    "SnapshotNotFound",
    "SnapshotReleased",
]
