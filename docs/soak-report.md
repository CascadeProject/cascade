# Offline AWS soak report

I use this reviewer **after** the Linux driver has archived a run. It is separate from the frozen
Cascade 1.18.1 cluster kit: no installation on the driver, AWS account, SSH access or live broker is needed.
I never update the kit in place during a campaign. The `source` profile and other kit versions cannot qualify
the published three-host image here.

## Review a handoff

Ask for two directories, `smoke` and `full`, each containing the matching `evidence.tar.gz` and
`evidence.sha256`. Keep the original pairs unchanged in private storage. Do not copy the driver's
`private` folder, keys or working logs. I verify the handoff source separately: a checksum detects corruption,
not someone replacing both files. I keep EC2/AZ and storage inventory separately; distinct host hashes
do not establish AZ independence.

From the repository root with Python 3.12+ on Windows:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r scripts/soak-report/requirements.txt
.\.venv\Scripts\python.exe scripts/soak-report/report.py artifacts/full --smoke artifacts/smoke --out artifacts/review
```

On Linux:

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r scripts/soak-report/requirements.txt
.venv/bin/python scripts/soak-report/report.py artifacts/full --smoke artifacts/smoke --out artifacts/review
```

Use a new output directory for each review. After dependency installation the tool runs offline.
It streams the archive without extraction. I read `report.html` for charts, `report.pdf` for handoff
and `summary.json` for exact series and counters. Each point is UTC epoch seconds, heap bytes,
data bytes, available bytes and observed restart index. The reports omit SSH users, addresses,
machine hashes and raw log lines. I still treat the reports as operational data.

| Verdict | Exit | Meaning |
|---|---|---|
| PASS | 0 | Both matching archives passed the 1.18.1 cluster checks. |
| FAIL | 1 | Driver failure or a failed workload, broker health, resource or data-integrity check. |
| INCONCLUSIVE | 2 | Evidence is missing, inconsistent, corrupted, unsupported or smoke-only. |

I require both exit 0 and a fresh report. A CLI, dependency or output error is never a passing run.
I keep the kit's original offline `soak.py verify` results as well. This report does not replace them.

## Reading the evidence

I check release, kit hash, image digests, duration, host and engine identities, smoke linkage, eight tenant
ledgers, aborts, replay counts, election history, TLS reload sequence, resource peaks and final audit.
The archive contains ledger summaries, not the original payloads. The driver performs exact replay.
The full restart window runs from the last pre-restart sample to confirmation after restart. This is
not measured client downtime. Election times mark completion, not the beginning of the interruption.

Charts break across JVM restarts and gaps above five minutes. A gap above 15 minutes outside the full
restart needs investigation. A REVIEW flag means four consecutive five-minute sampled heap minima rose
by at least ten percentage points of the JVM limit in total, within one observed lifetime. Short lifetimes
can leave too few samples. This is a diagnostic signal, not proof of a leak. The archived heap is not
RSS and does not include the [additional GC metrics](operations.md#monitoring-after-1181) in newer builds.

A pass does not qualify network partitions, device loss, rolling upgrades or maximum throughput.
I review those separately in the [qualification plan](qualification.md).
