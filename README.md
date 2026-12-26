# OCI A1 hunt

GitHub Actions automation that hunts for an Oracle Cloud Infrastructure **Always Free** Ampere A1 instance (`VM.Standard.A1.Flex`, **2 OCPU / 12 GB**, **200 GB** boot volume) in the tenancy's home region while your own laptop stays off.

This is a port of a local retry loop (`a1-retry.py`) to GitHub Actions.

## How it works

- One GitHub Actions run hunts continuously for **5 hours 15 minutes** (`RUN_SECONDS=18900`):
  - Read-only `CreateComputeCapacityReport` polling every 10s (±2s jitter) — launches immediately if it reports `AVAILABLE`.
  - Real `launch_instance` direct probe about every 150s even while the report says `OUT_OF_HOST_CAPACITY` (the report is only a best-effort snapshot and can miss slots).
  - Roughly **two real 2 OCPU / 12 GB launch attempts per 5 minutes** (~24/hour).
- When the 5h15m window ends with no instance, the job queues the next run of this workflow itself using `workflow_dispatch` (the same `GITHUB_TOKEN` the run already has). A `*/15 * * * *` cron remains only as a backup; GitHub's scheduled triggers can be delayed or dropped and are not relied on for continuity.
- `concurrency` (group `oci-a1-hunt`, `cancel-in-progress: false`) guarantees only one hunt run executes at a time, and the lock file is a second guard.
- Pre-launch Always Free guardrails, measured against live tenancy state across active compartments and availability domains:
  - A1 total `<= 2 OCPU / 12 GB` after adding this instance
  - block + boot storage total `<= 200 GB` after adding the 200 GB boot volume (so no other volumes may exist)
  - shape allowlist: `VM.Standard.A1.Flex` only
  - home region check, Oracle web-endpoint clock-skew check, in-transit encryption on
- Duplicate protection: fail-closed instance list before every launch, `opc_retry_token` reuse/reconciliation on ambiguous errors, one running loop via `concurrency` + lock file.
- Error handling: capacity → keep polling; HTTP 429 on launch → block launches 900s→1800s (honours `Retry-After`); auth/quota/parameter errors → stop loudly (and do not chain, so a broken setup does not loop silently); network/list/storage failures → back off and never launch blind.
- On success, waits for `RUNNING`, looks up the public IP, writes `~/a1-result.txt`, opens a **GitHub issue** with the IP, and **disables the workflow** so it never launches again.

## Required repository secrets

| Secret | Value |
| --- | --- |
| `OCI_CONFIG` | OCI config file content, with `key_file = /home/runner/.oci/oci_api_key.pem` |
| `OCI_API_KEY` | Contents of the OCI API private key PEM |
| `OCI_SSH_PUBLIC_KEY` | Public key line to install for `ubuntu` (e.g. `oci_main.pub`) |

Set up a dedicated API key in OCI, add it here, and **delete that API key once the instance exists**.

## Verification status

- Guardrail helpers, classifier, retry-token logic, status handling: unit-tested locally on the source loop.
- Verified on GitHub Actions (2026-12-26, two `workflow_dispatch` runs): Ubuntu runner installed the OCI SDK, wrote secrets to files, authenticated, resolved image/subnet, passed clock/home-region checks and guardrails, polled the capacity report, made 2 real `launch_instance` probes per short run (all returned out of host capacity), and exited cleanly.
- Verified separately on this repo: a workflow step using `GITHUB_TOKEN` with `actions: write` can dispatch another `workflow_dispatch` workflow run (test workflows since removed).
- **Not yet verified live:** the full 5h15m window chaining into the next run, and the complete `launch → PROVISIONING → RUNNING → public IP → issue/disable` path. No Always Free A1 capacity has been available yet.
- GitHub-hosted runner cron can be delayed or occasionally skipped at busy times; the self-chaining design exists so continuity does not depend on it.

## Notes

- Do not commit keys, config, OCIDs or logs. This repository only needs the workflow, `a1-retry.py`, `requirements.txt` and this README.
- Keep the instance busy enough to avoid Oracle's idle-reclamation rule (7-day p95 CPU, network and memory under 20%).
