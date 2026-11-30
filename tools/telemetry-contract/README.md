# Guardrails for go-redis pull requests

This directory contains the two checks used in the fork's guardrails demos and
the code that verifies a decision. Start with the
[read-only collection workflow](../../.github/workflows/telemetry-contract.yml)
and follow the result into the
[trusted review workflow](../../.github/workflows/telemetry-review.yml).
The [checkbox publisher](../../.github/workflows/negative-checkbox-publish.yml)
and [checkbox edit verifier](../../.github/workflows/negative-checkbox-edit.yml)
show the report and handle a click directly in the PR.

## Implementation

| Stage | Where to read | Responsibility |
| --- | --- | --- |
| Collect | [Go scanner](scan.go), [comparison](compare.go), [public API check](public_api.sh) | Run the target branch's tools against the target and the proposed merge. Compare OTel and Prometheus declarations and look for incompatible changes to the exported root Go package. |
| Assemble | [Report builder](multi_report.py), [manifest builder](prepare.py) | Write one result for each check, the human-readable diff and the identities of the PR, commits and collection run. |
| Publish and verify | [Controller](controller.py), [validation](gate.py), [approval reuse](approval_reuse.py) | Trusted code from the default branch validates the report and current candidate before it updates the required status on the PR head. A clean report passes automatically. A failed or incomplete collection blocks merging. |
| Record a decision | [Environment workflow](../../.github/workflows/telemetry-review.yml), [reaction and label verifier](alternative_gate.py), [recheck workflow](../../.github/workflows/negative-decision.yml), [checkbox verifier](../negative-checkbox/checkbox_gate.py) | Check the actor's current repository role (`admin` or `maintain`) and bind the decision to the active report. A new collection can reuse an approval only if its findings and relevant conditions match and the original evidence still verifies. |

## Live demos

Each example intentionally changes telemetry and the public Go API. Those example
changes live on the PR's head branch. Its target branch provides the baseline
and collector. The trusted event handlers run from the fork's default branch,
`telemetry-demo/base`. This implementation PR brings those two sides together
for code review.

| Review method | Example | What to look for |
| --- | --- | --- |
| Checkbox | [PR 37](https://github.com/ofekshenawa/go-redis/pull/37) into `negative-tests/checkbox` | A bot comment contains the diff and an Approve/Reject pair. A human click starts the edit verifier. Adding another attribute required a fresh decision. |
| GitHub Environment | [PR 23](https://github.com/ofekshenawa/go-redis/pull/23) into `negative-tests/environment` | Follow the report to the approval job. An unrelated rebase reused approval. A later attribute change required review. See also the [recorded rejection from PR 26](https://github.com/ofekshenawa/go-redis/actions/runs/45602594526). |
| Thumbs-up | [PR 20](https://github.com/ofekshenawa/go-redis/pull/20) into `negative-tests/reaction` | The reviewer reacts to the active report. A short poll or a manual recheck reads the reaction and verifies who made it. |
| Label | [PR 19](https://github.com/ofekshenawa/go-redis/pull/19) into `negative-tests/label` | Removing the report-specific label starts verification of the actor and report. |

The checkbox demo records **one decision for the whole report**. The proposed
next version gives each test a collapsible diff and its own Approve/Reject pair.
Final verification would start after every test with findings has a decision.

## Running and configuring the checks

Run these from the repository root. The [infrastructure test workflow](../../.github/workflows/negative-test-infrastructure.yml)
also runs them on changes to the workflows and tools.

```sh
(cd tools/telemetry-contract && GOWORK=off go test ./...)
(cd tools/telemetry-contract && python3 -m unittest discover)
(cd tools/negative-checkbox && python3 -m unittest discover)
```

The Environment demo requires a protected `telemetry-review` Environment with
required reviewers. The demo target branches use the required commit status
`Negative tests / telemetry-contract` and require an up-to-date candidate.
The checkbox demo calls the same collector through a [named workflow](../../.github/workflows/negative-checkbox-collect.yml),
so its trusted publisher can distinguish the method. The collector has read-only
access. Only trusted workflows handle the decision and publish its result.
For the inventory and the limits of static telemetry analysis, see [OTEL.md](OTEL.md).
