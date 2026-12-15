"""Delta Lake table storage through the deltalake Python package.

This is the open Delta Lake table format written locally through
the deltalake Python package, with a transaction log per table.
"""

from pathlib import Path

import pandas as pd
from deltalake import DeltaTable, write_deltalake


def write_table(frame, path, partition_by=None):
    """Overwrite a Delta table with the given frame and return its version."""
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    write_deltalake(
        str(path),
        frame,
        mode="overwrite",
        schema_mode="overwrite",
        partition_by=partition_by,
    )
    return DeltaTable(str(path)).version()


def read_table(path):
    """Read a Delta table as a pandas frame, or None if it does not exist."""
    if not (Path(path) / "_delta_log").exists():
        return None
    return DeltaTable(str(path)).to_pyarrow_table(engine="datafusion").to_pandas()


def read_arrow(path):
    """Read a Delta table as a pyarrow table, or None if it does not exist."""
    if not (Path(path) / "_delta_log").exists():
        return None
    return DeltaTable(str(path)).to_pyarrow_table(engine="datafusion")


def empty_frame(columns_and_types):
    """Build an empty typed frame so empty tables keep a stable schema."""
    return pd.DataFrame(
        {name: pd.Series(dtype=dtype) for name, dtype in columns_and_types.items()}
    )
