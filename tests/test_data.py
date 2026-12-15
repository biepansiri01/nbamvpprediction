import pandas as pd
import pytest

from nba_mvp.data import DatasetValidationError, load_dataset


def valid_frame():
    return pd.DataFrame(
        {
            "Player": ["Player A", "Player B"],
            "YEAR": [2020, 2021],
            "Voting_Share": [0.8, 0.0],
            "PTS": [1000, 900],
            "AST": [200, 250],
            "TRB": [300, 400],
            "STL": [40, 50],
            "BLK": [20, 30],
            "MP/G": [30.0, 31.0],
            "BPM": [5.0, 4.0],
            "TS%": [0.6, 0.58],
            "USG%": [25.0, 24.0],
            "WS": [10.0, 8.0],
        }
    )


def test_load_dataset_keeps_zero_voting_share_rows(tmp_path):
    path = tmp_path / "players.csv"
    valid_frame().to_csv(path, index=False)

    loaded = load_dataset(path)

    assert len(loaded) == 2
    assert 0.0 in loaded["Voting_Share"].tolist()


def test_load_dataset_rejects_duplicate_player_season(tmp_path):
    path = tmp_path / "players.csv"
    frame = pd.concat([valid_frame(), valid_frame().iloc[[0]]], ignore_index=True)
    frame.to_csv(path, index=False)

    with pytest.raises(DatasetValidationError, match="Duplicate"):
        load_dataset(path)


def test_load_dataset_rejects_out_of_range_target(tmp_path):
    path = tmp_path / "players.csv"
    frame = valid_frame()
    frame.loc[0, "Voting_Share"] = 1.2
    frame.to_csv(path, index=False)

    with pytest.raises(DatasetValidationError, match="between 0 and 1"):
        load_dataset(path)
