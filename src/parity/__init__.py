"""Data parity testing stage for the SAS-to-PySpark migration pipeline.

Other stages, including parsing, translation, and type alignment, land as
sibling packages under ``src/``.
"""

from .comparator import ParityResult, compare_dataframes
from .config import ParityConfig
from .reporter import write_reports

__all__ = ["ParityConfig", "ParityResult", "compare_dataframes", "write_reports"]
