"""Dataset loading and validation."""
from __future__ import annotations
from pathlib import Path
import pandas as pd

TARGET, SEASON, PLAYER = "Voting_Share", "YEAR", "Player"
# WIN% and G/TOT are intentionally excluded until traded-player team context
# is rebuilt correctly in the legacy feature engineering pipeline.
FEATURES = ["PTS", "AST", "TRB", "STL", "BLK", "MP/G", "BPM", "TS%", "USG%", "WS"]
REQUIRED_COLUMNS = [PLAYER, SEASON, TARGET, *FEATURES]

class DatasetValidationError(ValueError):
    """Raised when the input data violates the modelling contract."""

def load_dataset(path: str | Path) -> pd.DataFrame:
    """Load all player-seasons, including zero-vote players, and validate schema."""
    path = Path(path)
    if not path.is_file():
        raise FileNotFoundError(f"Dataset not found: {path}")
    frame = pd.read_csv(path)
    missing = sorted(set(REQUIRED_COLUMNS) - set(frame.columns))
    if missing:
        raise DatasetValidationError(f"Missing required columns: {missing}")
    frame = frame[REQUIRED_COLUMNS].copy()
    frame[PLAYER] = frame[PLAYER].astype("string").str.strip()
    for column in [SEASON, TARGET, *FEATURES]:
        frame[column] = pd.to_numeric(frame[column], errors="coerce")
    frame = frame.dropna(subset=[PLAYER, SEASON, TARGET])
    frame = frame[frame[PLAYER].ne("")]
    frame[SEASON] = frame[SEASON].astype(int)
    if frame.empty:
        raise DatasetValidationError("Dataset has no usable player-season rows.")
    if frame.duplicated([PLAYER, SEASON]).any():
        sample = frame.loc[frame.duplicated([PLAYER, SEASON], keep=False), [PLAYER, SEASON]].head(10)
        raise DatasetValidationError(f"Duplicate player-season records: {sample.to_dict('records')}")
    if not frame[TARGET].between(0, 1).all():
        raise DatasetValidationError("Voting_Share must be between 0 and 1.")
    return frame.sort_values([SEASON, PLAYER]).reset_index(drop=True)
