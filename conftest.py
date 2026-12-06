"""Pytest bootstrap for the src-layout engine: make ``wind_turbine_index`` importable
when tests are launched directly from the repository root without ``PYTHONPATH=src``
or an editable install. The runtime itself remains zero-dependency stdlib-only.
"""

from __future__ import annotations

import sys
from pathlib import Path

SRC_DIR = Path(__file__).resolve().parent / "src"
if SRC_DIR.is_dir() and str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))
