"""Online, zero-downtime migration and rechunking for Zarr v2 arrays on Redis.

The raster service exposes a small HTTP API for point reads/writes of a single
fixed-size 2-D int32 elevation array and an administrator operation that moves
the array from one Redis instance to another while changing its chunk shape.

All managed reads and writes go through :class:`raster_service.engine.RasterEngine`,
which guarantees that a switch never loses a confirmed write and that coordinate
identity is preserved across a rechunk even when source/target chunk numbers
cover different coordinate ranges.
"""

from .engine import (
    MigrationJob,
    RasterEngine,
    RasterError,
    ArrayNotFound,
    BadRequest,
    Conflict,
)
from .pair import (
    PairConfig,
    PairService,
    PairError,
    BadPairRequest,
    RectangleOutOfBounds,
    TargetConflict,
    NoTransferablePoints,
    OrderParamMismatch,
    SnapshotNotFound,
    SnapshotReleased,
)
from .pair_client import PairClient, PairClientError
from .handoff import HandoffService, HandoffPair, open_handoff_pair

__all__ = [
    "RasterEngine",
    "MigrationJob",
    "RasterError",
    "ArrayNotFound",
    "BadRequest",
    "Conflict",
    "PairService",
    "PairConfig",
    "PairError",
    "BadPairRequest",
    "RectangleOutOfBounds",
    "TargetConflict",
    "NoTransferablePoints",
    "OrderParamMismatch",
    "SnapshotNotFound",
    "SnapshotReleased",
    "PairClient",
    "PairClientError",
    "HandoffService",
    "HandoffPair",
    "open_handoff_pair",
]

__version__ = "1.1.0"
