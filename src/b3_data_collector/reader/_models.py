# src/b3_data_collector/reader/_models.py

"""
Value objects returned by the public reader API.

Holds only plain, immutable descriptions of what the reader produced. No
I/O happens here.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True, slots=True)
class FetchedFile:
    """
    A single S3 object written to a local file by a ``fetch_*_file`` call.

    Parameters
    ----------
    path : Path
        Local file the object was written to (the caller's ``dest``).
    s3_key : str
        Key of the object in the B3 bucket.
    sha256 : str
        Hex SHA-256 of the bytes written to ``path``, computed while
        writing.
    size_bytes : int
        Number of bytes written to ``path``.
    version_id : str | None
        S3 version of the object that was downloaded. With bucket
        versioning on, ``s3_key`` plus ``version_id`` identify the exact
        bytes; ``None`` when the bucket is not versioned.
    """

    path       : Path
    s3_key     : str
    sha256     : str
    size_bytes : int
    version_id : str | None
