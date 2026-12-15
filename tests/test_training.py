import pandas as pd

from nba_mvp.data import FEATURES, PLAYER, SEASON, TARGET
from nba_mvp.train import build_models, temporal_split


def sample_frame():
    rows = []
    for year in [2018, 2019, 2020]:
        for idx in range(8):
            row = {feature: float(idx + year % 10) for feature in FEATURES}
            row.update(
                {
                    PLAYER: f"Player {idx}",
                    SEASON: year,
                    TARGET: idx / 10,
                }
            )
            rows.append(row)
    return pd.DataFrame(rows)


def test_temporal_split_holds_out_latest_season():
    train, test = temporal_split(sample_frame())

    assert train[SEASON].max() == 2019
    assert test[SEASON].unique().tolist() == [2020]


def test_baseline_models_fit_and_predict():
    frame = sample_frame()
    train, test = temporal_split(frame)

    for model in build_models().values():
        model.fit(train[FEATURES], train[TARGET])
        predictions = model.predict(test[FEATURES])
        assert len(predictions) == len(test)
