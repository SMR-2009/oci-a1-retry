# OCI A1 hunt

GitHub Actions automation that hunts for an Oracle Cloud Infrastructure **Always Free** Ampere A1 instance (`VM.Standard.A1.Flex`, **2 OCPU / 12 GB**, **200 GB** boot volume) in the tenancy's home region while your own laptop stays off.

This is a port of a local retry loop (`a1-retry.py`) to GitHub Actions.

## How it works

- One GitHub Actions run hunts continuously for **5 hours 15 minutes** (`RUN_SECONDS=18900`):
  - Real `launch_instance` attempt for **2 OCPU / 12 GB** every **120 seconds** (~30/hour), rotating across availability domains. No read-only capacity-report polling is used.
  - This follows the direct-launch approach used by community scripts (GhostDev ~60s rounds, controlcloud ~120s, startups.town/CodeWing ~13-15 min); 120s matches the moderate ControlCloud pace while staying above the 60-70s zone that triggered 429s.
- When the 5h15m window ends with no instance, the job queues the next run of this workflow itself using `workflow_dispatch` (the same `GITHUB_TOKEN` the run already has). A `7,22,37,52 * * * *` cron (offset from the top of the hour) remains only as a backup; GitHub's scheduled triggers can be delayed or dropped and are not relied on for continuity.
- `concurrency` (group `oci-a1-hunt`, `cancel-in-progress: false`) guarantees only one hunt run executes at a time; the lock file is a second guard for multiple processes on the same machine only. Do not run a local copy while the Actions hunt is active.
- Pre-launch Always Free guardrails, measured against live tenancy state across active compartments and availability domains:
  - A1 total `<= 2 OCPU / 12 GB` after adding this instance
  - block + boot storage total `<= 200 GB` after adding the 200 GB boot volume (so no other volumes may exist)
  - shape allowlist: `VM.Standard.A1.Flex` only
  - region hard-pinned to `ap-mumbai-1`; fails closed unless both the configured region and the tenancy home region are `ap-mumbai-1`, and transient home-region lookup errors are retried instead of continuing
  - Oracle web-endpoint clock-skew check, in-transit encryption on
- Duplicate protection: fail-closed instance list before every launch, `opc_retry_token` reuse/reconciliation on ambiguous errors (a reused token stays pinned to the same availability domain as the original request), one running loop via `concurrency` + lock file.
- Error handling: capacity → keep probing every 120s; HTTP 429 / `TooManyRequests` on launch → block launches 900s→1800s (doubling is kept across capacity probes and resets only after a successful launch; numeric `Retry-After` is honoured if OCI sends the header — community-observed, not guaranteed by Oracle's API docs); auth/quota/parameter errors → stop loudly, do not chain, and disable the workflow so the cron backup cannot retry a broken setup; network/list/storage failures → back off without launching blind. Startup resolution is bounded by the same `RUN_SECONDS` deadline, so a broken setup cannot burn the 350-minute job timeout without chaining.
- On success, waits for `RUNNING`, looks up the public IP (retrying transient/404 results up to 5 minutes = 60 × 5 s before writing `PENDING`), writes `~/a1-result.txt`, opens a **GitHub issue** with the IP, and **disables the workflow** so it never launches again. Publish errors are reported with `::error::` and a non-zero exit, but the chain condition checks `steps.hunt.outcome`, so a Publish failure does not block chaining when the hunt itself succeeded.

## How it compares (Dec 2026)

| Project | Trigger / continuity | Launch attempts | Size | Extra safeguards |
| --- | --- | --- | --- | --- |
| **This repo** | 5h15m window, self-chains next run via `workflow_dispatch`; cron backup | real launch every 120s (~30/hr) | 2 OCPU / 12 GB / 200 GB boot | retry token + reconcile pinned to same AD, tenancy-wide storage/OCPU guardrails, hard-pinned Mumbai/home-region + clock checks, compartments, issue + auto-disable |
| [MuhammadAhmadRaza087/oracle_sniper](https://github.com/MuhammadAhmadRaza087/oracle_sniper) (38★, 220 forks) | cron every 15 min, 25-min run; relies on cron (no self-chain) | round every 60s: 2/12 then 1/6 (3s apart) | 2/12 fallback 1/6, 100 GB boot | duplicate name check, masks OCIDs/IPs, email, auto-disable; no retry token / guardrails |
| [carlosblm/oracle-vps-retry](https://github.com/carlosblm/oracle-vps-retry) | 5h30m window, self-chains next run via `workflow_dispatch`; 6h cron backup | every 90s | 1 OCPU / 6 GB only | issue + auto-disable; no retry token / guardrails |
| [MadManJohnSmith/oci-a1-capacity](https://github.com/MadManJohnSmith/oci-a1-capacity) | local systemd primary; optional workflow chains short runs via `repository_dispatch` | one attempt per run (dispatch chained) | 2/12 (configurable) | `opc_retry_token`, reconciliation, Retry-After ≤600s; workflow currently disabled in favour of local monitor |
| [hariharank6/oci-retry-action](https://github.com/hariharank6/oci-retry-action) | cron every 5 min, one attempt/run | one per cron tick | 2/12 | Node SDK, duplicate check, auto-disable; no retry token / guardrails |
| [pahujarvp/oci-mumbai-hunter](https://github.com/pahujarvp/oci-mumbai-hunter) | cron every 30 min, 25-min job loop | every 60s | 2/12, 50 GB | Mumbai-focused; hardcoded compartment OCID in workflow; no retry token / guardrails |
| [asim13june/oci-a1-launcher](https://github.com/asim13june/oci-a1-launcher) | cron every 30 min, 5.5h job loop; relies on cron to restart | 60s rounds, 2/12 then 1/6 | 2/12 or 1/6, 100 GB | also Micro VMs, notifications; no retry token / guardrails |

Deliberately different from most of the crowd: we use **2 OCPU / 12 GB only** (no 1 OCPU / 6 GB fallback), **200 GB boot**, **120s** between real launches (moderate: above the 60-70s zone that triggered tenant 429s, and matching ControlCloud; `oracle_sniper`/`carlosblm` go faster), **no capacity-report gating** (Oracle's report is best-effort and can be wrong both ways — oracle/oci-cli#748), and a **pinned Python SDK** instead of installing the OCI CLI every run.

## Required repository secrets

| Secret | Value |
| --- | --- |
| `OCI_CONFIG` | OCI config file content, with `key_file = /home/runner/.oci/oci_api_key.pem` |
| `OCI_API_KEY` | Contents of the OCI API private key PEM |
| `OCI_SSH_PUBLIC_KEY` | Public key line to install for `ubuntu` (e.g. `oci_main.pub`) |

Set up a dedicated API key in OCI, add it here, and **delete that API key once the instance exists**.

## Verification status

- Guardrail helpers, classifier, retry-token logic, status handling: unit-tested locally on the source loop.
- 2027-01-02 audit fixes: hard-pinned `ap-mumbai-1` + fail-closed home-region lookup, startup retry deadline, 429 classification prioritized ahead of capacity wording, retry-token AD pinning, fatal exception surfacing in RUNNING/IP polling, deadline-bounded waits in the hunt loop, `rate_block` retained across capacity probes, workflow publish failures reported, and workflow disabled on `fatal_error`. Mocked tests + `py_compile` + YAML parse + read-only `--check` passed.
- Verified on GitHub Actions (2026-12-26, two short `workflow_dispatch` runs of the earlier polling version): Ubuntu runner installed the OCI SDK, wrote secrets to files, authenticated, resolved image/subnet, passed clock/home-region checks and guardrails, made real `launch_instance` probes (all returned out of host capacity), and exited cleanly.
- Verified locally with the direct-launch-only script (15s window, earlier 150s setting): started, logged `next direct launch probe in 6s`, ran one real `launch_instance` probe at ~10s (capacity gone), logged `next direct probe in 150s`, and exited cleanly at the window deadline. Changed to 120s on 2026-12-28.
- Verified separately on this repo: a workflow step using `GITHUB_TOKEN` with `actions: write` can dispatch another `workflow_dispatch` workflow run (test workflows since removed).
- **Not yet verified live:** the full 5h15m window chaining into the next run, and the complete `launch → PROVISIONING → RUNNING → public IP → issue/disable` path. No Always Free A1 capacity has been available yet.
- GitHub-hosted runner cron can be delayed or occasionally skipped at busy times (2026 measurements: many `*/5`/`*/15` schedules delivered far fewer runs than asked; GitHub docs call it best-effort). The self-chaining design exists so continuity does not depend on it.
- 2026-12-26 workflow hardening: `actions/checkout@v7` with `persist-credentials: false`, `actions/setup-python@v7`, cron offset to `7,22,37,52 * * * *`, owner assigned on the success issue. These edits are YAML-validated; the next chained run (not the then-running job) picks them up.

## Stopping / restarting

```bash
gh workflow disable hunt.yml -R SMR-2009/oci-a1-retry   # stop future runs (does not cancel the active job)
gh run list -R SMR-2009/oci-a1-retry --workflow hunt.yml --limit 1
gh run cancel <run-id> -R SMR-2009/oci-a1-retry         # cancel the active long job
gh workflow enable hunt.yml -R SMR-2009/oci-a1-retry
gh workflow run hunt.yml -R SMR-2009/oci-a1-retry       # start a fresh run
```

If a run reaches `RUNNING` but the public IP lookup still shows `PENDING`, the chain step keeps going (does not treat PENDING as success) so the next run can pick up the IP, open the issue and disable the workflow.

## Notes

- GitHub Additional Product Terms (effective 2026-08-27) say GitHub-hosted runners must not be used for activity unrelated to the production, testing, deployment or publication of the associated project, and that excessive usage in public repositories may lead to restrictions. hitrov/oci-arm-host-capacity's README explicitly warns that an endless GitHub Actions run violates the Terms of Use, and Project Pythia documented an account shadowban citing the Actions terms. This repo runs its own tool continuously via self-chaining; if GitHub objects, reduce to scheduled/manual runs or host it on a server you control.
- Do not commit keys, config, OCIDs or logs. This repository only needs the workflow, `a1-retry.py`, `requirements.txt` and this README.
- Exposure trade-off: this repo is public, and after a successful launch the Actions logs, step summary and success issue expose the instance OCID and public IP (the image/subnet OCIDs appear in logs/`--check`). That is deliberate so the result is visible without a private notification channel. If that is unacceptable, make the repo private (private Actions consume minutes and change GitHub terms/cost) or strip the summary/issue fields and use a private notification.
- Supply-chain note: `actions/checkout@v7` and `actions/setup-python@v7` are mutable major tags, and `requirements.txt` pins `oci==2.195.1` without hashes or transitive pins. Pin action SHAs and use a hashed lockfile if you want stricter supply-chain hardening.
- Keep the instance busy enough to avoid Oracle's idle-reclamation rule (7-day p95 CPU, network and memory under 20%).
