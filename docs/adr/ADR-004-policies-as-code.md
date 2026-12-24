# ADR-004 — Policies as code

## Context

Detection alone does not govern. A team fixes an idle cluster in January; in February someone creates another one without auto-termination, and the waste finding fires again. Databricks cluster policies can prevent the misconfiguration at creation time — but a policy applied carelessly breaks legitimate workloads and gets removed, taking governance credibility with it.

## Decision

Ship cluster policies as versioned definitions in `config/cluster_policies.json`, in the Databricks policy JSON shape: fixed auto-termination, job-compute-only for scheduled workloads, a node-type allowlist, and Photon required for SQL workloads. The repo defines and documents them; applying them is a reviewed workspace-admin action, staged per the runbook. Nothing in this repo auto-applies a policy.

## Alternatives considered

- **Detection only, no policies** — simpler and safer, but the same findings recur forever and the platform becomes a nagging report. Rejected as the end state; it is the correct starting state.
- **Auto-apply policies from the notebooks** — dangerous. A notebook that mutates workspace governance without review is exactly the kind of automation that causes incidents. Rejected.
- **Policies in the admin UI only** — unversioned, unreviewable, and invisible to the teams they constrain. Rejected; policy belongs in git next to the rules that motivated it.

## Consequences

- Each policy traces back to a waste rule: the finding proves the problem exists, the policy stops it recurring, and the finding count afterwards proves the policy works.
- Staging is mandatory in the runbook: review with affected teams, attach to one team first, watch findings for two weeks.
- Policy definitions drift from platform reality over time (new node types, new runtimes); they are reviewed like code, in the same repo, on the same cadence as the rules.
