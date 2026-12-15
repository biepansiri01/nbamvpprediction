# NBA MVP Voting Share Prediction

A reproducible machine-learning project that estimates player-season NBA MVP
voting share from end-of-season player statistics.

## Refactor branch

The `production-ready-refactor` branch adds a Python package, input validation,
chronological holdout evaluation, reproducible model pipelines, ranking metrics,
automated tests, and saved model/prediction artifacts. The original notebook
and legacy data-preparation script remain unchanged for reference.

## Modelling decisions

- Keep every player-season, including zero-vote players. Training only on
  positive-vote players and predicting for all players creates a population
  mismatch.
- Hold out the latest season rather than randomly splitting player rows.
- Fit imputation and scaling inside sklearn pipelines to avoid holdout leakage.
- Evaluate ranking quality as well as regression error.
- Exclude legacy `WIN%` and `G/TOT` until team context is correctly rebuilt for
  players traded during a season.

## Setup

Python 3.10+:

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
pip install -e ".[dev]"
```

## Train and evaluate

```bash
nba-mvp-train --data nbastat/PlayerStat.csv --output artifacts
```

The command writes fitted models, ranked predictions, and `metrics.json`.

## Tests

```bash
pytest
```

## Remaining production work

1. Audit the existing CSV for duplicate player-season records, nulls, season
   coverage, and traded-player aggregation before trusting reported metrics.
2. Replace the scraper's fragile HTML assumptions with cached, versioned
   ingestion and explicit schema checks.
3. Add expanding-window backtests across multiple seasons before choosing a
   champion model.
4. An in-season forecast needs point-in-time features and cut-off dates; this
   dataset currently represents end-of-season statistics.

## Layout

```text
src/nba_mvp/  # data contract and training pipeline
tests/        # validation and model smoke tests
```
