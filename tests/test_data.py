import pandas as pd
import pytest
from nba_mvp.data import DatasetValidationError, load_dataset

def sample():
    return pd.DataFrame({
        "Player": ["A", "B"], "YEAR": [2020, 2021], "Voting_Share": [0.8, 0.0],
        "PTS": [100, 90], "AST": [20, 25], "TRB": [30, 40], "STL": [4, 5],
        "BLK": [2, 3], "MP/G": [30., 31.], "BPM": [5., 4.], "TS%": [.6, .58],
        "USG%": [25., 24.], "WS": [10., 8.]
    })

def test_zero_vote_rows_are_kept(tmp_path):
    path = tmp_path / "players.csv"
    sample().to_csv(path, index=False)
    assert 0.0 in load_dataset(path)["Voting_Share"].tolist()

def test_duplicate_player_season_is_rejected(tmp_path):
    path = tmp_path / "players.csv"
    pd.concat([sample(), sample().iloc[[0]]]).to_csv(path, index=False)
    with pytest.raises(DatasetValidationError, match="Duplicate"):
        load_dataset(path)

def test_target_outside_range_is_rejected(tmp_path):
    path = tmp_path / "players.csv"
    data = sample()
    data.loc[0, "Voting_Share"] = 1.2
    data.to_csv(path, index=False)
    with pytest.raises(DatasetValidationError, match="between 0 and 1"):
        load_dataset(path)
