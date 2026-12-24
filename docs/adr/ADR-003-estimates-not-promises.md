# ADR-003 — Estimates, not promises

## Context

FinOps work lives or dies on credibility. The fastest way to lose it is to announce a saving that never appears on the bill. Estimated waste (idle DBU projected over a month) and estimated impact (what a fix might save) are inherently uncertain: workloads change, prices vary by tier and region, and some fixes trade cost for runtime.

## Decision

Every figure the platform emits is labelled an estimate to verify. Recommendations carry an estimated impact **range**, a confidence level, and a `verify_step` — the exact measurement that proves whether the change worked. The DBU price is a single labelled assumption (`dbu_price_usd` in `config/budgets.json`) to replace with the contracted rate. Savings are reported only after re-measurement, per the runbook's first rule.

## Alternatives considered

- **Point estimates without ranges** — cleaner in a slide, wrong in reality. A single number invites being quoted as a commitment. Rejected.
- **No estimates at all, findings only** — honest but useless for prioritisation: teams need to know which finding to fix first, and estimated DBU is the ranking key. Rejected.
- **Vendor-style "guaranteed savings" framing** — rejected outright. This platform has measured nothing; claiming otherwise would be fabrication.

## Consequences

- Findings are ranked by estimated monthly waste in DBU, so the biggest suspected waste is fixed first — while everyone understands the ranking is an estimate.
- The verify step makes each recommendation falsifiable. When an estimate misses, the miss is recorded in the monthly review template, which improves future estimates instead of hiding them.
- Cost figures are planning numbers under a stated price assumption, never a bill. Finance reconciles against the cloud invoice, not against this platform.
