"""Train and evaluate MVP voting-share models using chronological seasons."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
from scipy.stats import spearmanr
from sklearn.ensemble import RandomForestRegressor
from sklearn.impute import SimpleImputer
from sklearn.linear_model import Ridge
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from nba_mvp.data import FEATURES, PLAYER, SEASON, TARGET, load_dataset


def temporal_split(frame: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Hold out the latest complete season; never randomly mix seasons."""
    seasons = sorted(frame[SEASON].unique())
    if len(seasons) < 2:
        raise ValueError("At least two distinct seasons are required.")
    holdout_season = seasons[-1]
    train = frame.loc[frame[SEASON] < holdout_season].copy()
    test = frame.loc[frame[SEASON] == holdout_season].copy()
    if train.empty or test.empty:
        raise ValueError("Unable to create a chronological train/test split.")
    return train, test


def build_models() -> dict[str, Pipeline]:
    """Return reproducible baseline models with preprocessing inside pipelines."""
    return {
        "ridge": Pipeline(
            steps=[
                ("imputer", SimpleImputer(strategy="median", add_indicator=True)),
                ("scaler", StandardScaler()),
                ("model", Ridge(alpha=10.0)),
            ]
        ),
        "random_forest": Pipeline(
            steps=[
                ("imputer", SimpleImputer(strategy="median", add_indicator=True)),
                (
                    "model",
                    RandomForestRegressor(
                        n_estimators=500,
                        min_samples_leaf=2,
                        max_features=0.8,
                        random_state=42,
                        n_jobs=-1,
                    ),
                ),
            ]
        ),
    }


def evaluate(y_true: pd.Series, y_pred: np.ndarray, players: pd.Series) -> dict:
    """Calculate regression and ranking-oriented metrics for one season."""
    y_true_array = np.asarray(y_true, dtype=float)
    y_pred_array = np.clip(np.asarray(y_pred, dtype=float), 0.0, 1.0)
    rho = spearmanr(y_true_array, y_pred_array).statistic
    ranking = pd.DataFrame(
        {"player": players.to_numpy(), "actual": y_true_array, "predicted": y_pred_array}
    )
    actual_winner = ranking.loc[ranking["actual"].idxmax(), "player"]
    predicted_winner = ranking.loc[ranking["predicted"].idxmax(), "player"]
    top5_actual = set(ranking.nlargest(min(5, len(ranking)), "actual")["player"])
    top5_predicted = set(ranking.nlargest(min(5, len(ranking)), "predicted")["player"])

    return {
        "mae": float(mean_absolute_error(y_true_array, y_pred_array)),
        "rmse": float(np.sqrt(mean_squared_error(y_true_array, y_pred_array))),
        "r2": float(r2_score(y_true_array, y_pred_array)),
        "spearman": float(rho) if np.isfinite(rho) else None,
        "winner_correct": bool(actual_winner == predicted_winner),
        "top5_overlap": len(top5_actual & top5_predicted),
    }


def run_training(dataset_path: Path, output_dir: Path) -> dict:
    frame = load_dataset(dataset_path)
    train, test = temporal_split(frame)
    x_train, y_train = train[FEATURES], train[TARGET]
    x_test, y_test = test[FEATURES], test[TARGET]

    output_dir.mkdir(parents=True, exist_ok=True)
    results = {
        "train_seasons": sorted(train[SEASON].unique().tolist()),
        "test_season": int(test[SEASON].iloc[0]),
        "train_rows": int(len(train)),
        "test_rows": int(len(test)),
        "models": {},
    }

    for name, pipeline in build_models().items():
        pipeline.fit(x_train, y_train)
        predictions = pipeline.predict(x_test)
        results["models"][name] = evaluate(y_test, predictions, test[PLAYER])
        joblib.dump(pipeline, output_dir / f"{name}.joblib")

        ranked = pd.DataFrame(
            {
                "Player": test[PLAYER].to_numpy(),
                "Actual_Voting_Share": y_test.to_numpy(),
                "Predicted_Voting_Share": np.clip(predictions, 0.0, 1.0),
            }
        ).sort_values("Predicted_Voting_Share", ascending=False)
        ranked.to_csv(output_dir / f"{name}_predictions.csv", index=False)

    (output_dir / "metrics.json").write_text(
        json.dumps(results, indent=2), encoding="utf-8"
    )
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, default=Path("nbastat/PlayerStat.csv"))
    parser.add_argument("--output", type=Path, default=Path("artifacts"))
    args = parser.parse_args()

    metrics = run_training(args.data, args.output)
    print(json.dumps(metrics, indent=2))


if __name__ == "__main__":
    main()
