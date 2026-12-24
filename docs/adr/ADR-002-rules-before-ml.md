# ADR-002 — Rules before ML

## Context

Waste and performance problems can be detected with explicit rules (idle minutes above a threshold, task-duration ratio above a cut-off) or with ML models (anomaly detection, cost forecasting, right-sizing recommenders). ML sounds more advanced; the question is what a governance platform should ship first.

## Decision

Rules first. Waste detection is config-driven rules in `config/waste_rules.json`; diagnostics are stated signal thresholds; the only statistics are a z-score against rolling history for spend anomalies, with the threshold (|z| > 3) stated as a design choice.

## Alternatives considered

- **ML anomaly detection on spend** — handles seasonality better than a z-score, but needs months of clean history, produces scores nobody can explain to a team being charged, and fails silently when the data shifts. Deferred until rule-based history exists to train and validate against.
- **ML right-sizing** — attractive, but a recommendation to shrink a cluster must come with evidence a job owner accepts. "Idle 19 hours a day" is evidence; a model score is not.
- **No detection, dashboards only** — cheaper to build, but a dashboard nobody opens governs nothing. The platform must emit findings and raise on critical budgets.

## Consequences

- Every finding is explainable in one sentence with its evidence values attached, which is what makes teams act on it.
- Thresholds are visible design choices that must be tuned per workspace; the runbook says to tune against two weeks of real data before showing findings to teams.
- The healthy control job in the synthetic data guards the rules against over-flagging: a rule change that flags it is wrong by construction.
