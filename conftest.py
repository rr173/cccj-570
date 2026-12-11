"""Root pytest bootstrap for the /workspace task repository.

Ensures the repository root (containing the ``raster_service`` package and the
bundled Zarr v2 source tree) is importable regardless of the test file's
location or the pytest launcher used.  A workspace-local ``.pydeps`` target
(if provisioned) is appended as a fallback for third-party dependencies; the
normal site-packages take precedence.  Test modules that need it also insert
the path themselves, so this is purely belt-and-braces.
"""

import sys
from pathlib import Path

_ROOT = Path(__file__).resolve().parent
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

_PYDEPS = _ROOT / ".pydeps"
if _PYDEPS.is_dir() and str(_PYDEPS) not in sys.path:
    sys.path.append(str(_PYDEPS))
