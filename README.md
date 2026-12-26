# OCI A1 hunt

GitHub Actions automation that hunts for an Oracle Cloud Infrastructure **Always Free** Ampere A1 instance (`VM.Standard.A1.Flex`, **2 OCPU / 12 GB**, **200 GB** boot volume) in the tenancy's home region while your own laptop stays off.

This is a port of a local retry loop (`a1-retry.py`) to GitHub Actions.

## How it works

- Runs on a schedule every 5 minutes (`*/5 * * * *`) plus manual `workflow_dispatch`. GitHub may delay or occasionally drop a scheduled run at busy times.
- Each run has a **200 second** hunt window:
  - Read-only `CreateComputeCapacityReport` polling every 10s (±2s jitter) — launches immediately if it reports `AVAILABLE`.
  - Real `launch_instance` direct probe about every 150s even while the report says `OUT_OF_HOST_CAPACITY` (the report is only a best-effort snapshot and can miss slots).
  - So roughly **two real 2 OCPU / 12 GB launch attempts per run**, ~24/hour while GitHub schedules on time.
- Pre-launch Always Free guardrails, measured against live tenancy state across active compartments and availability domains:
  - A1 total `<= 2 OCPU / 12 GB` after adding this instance
  - block + boot storage total `<= 200 GB` after adding the 200 GB boot volume (so no other volumes may exist)
  - shape allowlist: `VM.Standard.A1.Flex` only
  - home region check, Oracle web-endpoint clock-skew check, in-transit encryption on
- Duplicate protection: fail-closed instance list before every launch, `opc_retry_token` reuse/reconciliation on ambiguous errors, one running loop per repo via `concurrency` + lock file.
- Error handling: capacity → keep polling; HTTP 429 on launch → block launches 900s→1800s (honours `Retry-After`); auth/quota/parameter errors → stop loudly; network/list/storage failures → back off and never launch blind.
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
- Verified on GitHub Actions (2026-12-26, `workflow_dispatch` run): Ubuntu runner installed the OCI SDK, wrote secrets to files, authenticated, resolved image/subnet, passed clock/home-region checks and guardrails, polled the capacity report 17 times, made 2 real `launch_instance` probes (both returned out of host capacity), and exited cleanly at the 200s window.
- **Not yet verified live:** the complete `launch → PROVISIONING → RUNNING → public IP → issue/disable` path on this GitHub Actions runner. No Always Free A1 capacity has been available yet.
- GitHub-hosted runner cron can be delayed or occasionally skipped at busy times (GitHub docs); a run window may overlap, in which case `concurrency` queues the next run.
- Public repositories automatically disable scheduled workflows after 60 days with no repository activity.

## Notes

- Do not commit keys, config, OCIDs or logs. This repository only needs the workflow, `a1-retry.py`, `requirements.txt` and this README.
- Keep the instance busy enough to avoid Oracle's idle-reclamation rule (7-day p95 CPU, network and memory under 20%).
