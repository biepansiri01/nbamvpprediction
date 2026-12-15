"""Dataset loading and validation."""

from __future__ import annotations

from pathlib import Path

import pandas as pd

TARGET = "Voting_Share"
SEASON = "YEAR"
PLAYER = "Player"

# Exclude WIN% and G/TOT from the first production baseline: the legacy
# feature builder assigns one team context to multi-team players, which can
# make those two features inaccurate for traded players.
FEATURES = [
    "PTS",
    "AST",
    "TRB",
    "STL",
    "BLK",
    "MP/G",
    "BPM",
    "TS%",
    "USG%",
    "WS",
]

REQUIRED_COLUMNS = [PLAYER, SEASON, TARGET, *FEATURES]


class DatasetValidationError(ValueError):
    """Raised when the input dataset does not satisfy the model contract."""


def load_dataset(path: str | Path) -> pd.DataFrame:
    """Load the historical player-season dataset and enforce its schema."""
    path = Path(path)
    if not path.is_file():
        raise FileNotFoundError(f"Dataset not found: {path}")

    frame = pd.read_csv(path)
    missing = sorted(set(REQUIRED_COLUMNS) - set(frame.columns))
    if missing:
        raise DatasetValidationError(f"Missing required columns: {missing}")

    frame = frame[REQUIRED_COLUMNS].copy()
    frame[PLAYER] = frame[PLAYER].astype("string").str.strip()
    frame[SEASON] = pd.to_numeric(frame[SEASON], errors="coerce")
    frame[TARGET] = pd.to_numeric(frame[TARGET], errors="coerce")

    for column in FEATURES:
        frame[column] = pd.to_numeric(frame[column], errors="coerce")

    frame = frame.dropna(subset=[PLAYER, SEASON, TARGET])
    frame = frame[frame[PLAYER].ne("")]
    frame[SEASON] = frame[SEASON].astype(int)

    if frame.empty:
        raise DatasetValidationError("Dataset has no usable player-season rows.")
    if frame.duplicated([PLAYER, SEASON]).any():
        duplicates = frame.loc[
            frame.duplicated([PLAYER, SEASON], keep=False), [PLAYER, SEASON]
        ].head(10)
        raise DatasetValidationError(
            "Duplicate player-season records found. Resolve them before training. "
            f"Examples: {duplicates.to_dict(orient='records')}"
        )
    if not frame[TARGET].between(0, 1).all():
        raise DatasetValidationError("Voting_Share must be between 0 and 1.")

    return frame.sort_values([SEASON, PLAYER]).reset_index(drop=True)
