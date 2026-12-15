"""Train and evaluate MVP voting-share models with chronological holdout."""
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

def temporal_split(frame: pd.DataFrame):
    """Hold out the latest season; do not randomly mix rows across seasons."""
    seasons = sorted(frame[SEASON].unique())
    if len(seasons) < 2:
        raise ValueError("At least two distinct seasons are required.")
    latest = seasons[-1]
    train = frame.loc[frame[SEASON] < latest].copy()
    test = frame.loc[frame[SEASON] == latest].copy()
    if train.empty or test.empty:
        raise ValueError("Unable to create a chronological split.")
    return train, test

def build_models():
    """Build baselines with preprocessing fitted only on training data."""
    return {
        "ridge": Pipeline([
            ("imputer", SimpleImputer(strategy="median", add_indicator=True)),
            ("scaler", StandardScaler()),
            ("model", Ridge(alpha=10.0)),
        ]),
        "random_forest": Pipeline([
            ("imputer", SimpleImputer(strategy="median", add_indicator=True)),
            ("model", RandomForestRegressor(
                n_estimators=500, min_samples_leaf=2, max_features=0.8,
                random_state=42, n_jobs=-1
            )),
        ]),
    }

def evaluate(y_true, y_pred, players):
    """Return regression and candidate-ranking metrics for the held-out season."""
    actual = np.asarray(y_true, dtype=float)
    predicted = np.clip(np.asarray(y_pred, dtype=float), 0.0, 1.0)
    rho = spearmanr(actual, predicted).statistic
    result = pd.DataFrame({"player": np.asarray(players), "actual": actual, "predicted": predicted})
    actual_top5 = set(result.nlargest(min(5, len(result)), "actual")["player"])
    predicted_top5 = set(result.nlargest(min(5, len(result)), "predicted")["player"])
    return {
        "mae": float(mean_absolute_error(actual, predicted)),
        "rmse": float(np.sqrt(mean_squared_error(actual, predicted))),
        "r2": float(r2_score(actual, predicted)),
        "spearman": float(rho) if np.isfinite(rho) else None,
        "winner_correct": bool(result.loc[result["actual"].idxmax(), "player"] ==
                               result.loc[result["predicted"].idxmax(), "player"]),
        "top5_overlap": int(len(actual_top5 & predicted_top5)),
    }

def run_training(dataset_path: Path, output_dir: Path):
    frame = load_dataset(dataset_path)
    train, test = temporal_split(frame)
    output_dir.mkdir(parents=True, exist_ok=True)
    metrics = {
        "train_seasons": sorted(train[SEASON].unique().tolist()),
        "test_season": int(test[SEASON].iloc[0]),
        "train_rows": int(len(train)),
        "test_rows": int(len(test)),
        "models": {},
    }
    for name, model in build_models().items():
        model.fit(train[FEATURES], train[TARGET])
        prediction = model.predict(test[FEATURES])
        metrics["models"][name] = evaluate(test[TARGET], prediction, test[PLAYER])
        joblib.dump(model, output_dir / f"{name}.joblib")
        pd.DataFrame({
            "Player": test[PLAYER].to_numpy(),
            "Actual_Voting_Share": test[TARGET].to_numpy(),
            "Predicted_Voting_Share": np.clip(prediction, 0, 1),
        }).sort_values("Predicted_Voting_Share", ascending=False).to_csv(
            output_dir / f"{name}_predictions.csv", index=False
        )
    (output_dir / "metrics.json").write_text(json.dumps(metrics, indent=2), encoding="utf-8")
    return metrics

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, default=Path("nbastat/PlayerStat.csv"))
    parser.add_argument("--output", type=Path, default=Path("artifacts"))
    args = parser.parse_args()
    print(json.dumps(run_training(args.data, args.output), indent=2))

if __name__ == "__main__":
    main()
