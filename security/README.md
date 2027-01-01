# Container security audit and regression gate

**Initial review snapshot:** 2026-12-28. This is a local-development/portfolio security milestone, not a certification of production readiness.

## Scope and evidence

Eight images are covered by the existing Trivy CI workflow. The initial baseline was generated from the actual JSON reports: seven images from commit `e4837a0ad5df407ec0492f461c9dba4dc791d22f`, and the SeaweedFS 4.59 candidate from commit `14d6d72317ab54561cb9acd19cdb6497863d15db`. All initial source reports used Trivy 0.77.0 and the same vulnerability DB update (2026-12-28 13:15:19 UTC). Individual report SHA-256 hashes, image references, target identities, and findings are retained in `baseline.json`. The candidate's digest matches the promoted SeaweedFS image. Future scans of locally built images may differ; the gate intentionally requires review when new findings appear.

| Component | Initial findings | Snapshot findings | Critical | High |
| --- | ---: | ---: | ---: | ---: |
| Airflow | 1915 | 1915 | 6 | 289 |
| PostgreSQL | 1078 | 689 | 4 | 131 |
| Kafka | 75 | 8 | 0 | 4 |
| SeaweedFS | 38 | 0 | 0 | 0 |
| Grafana | 169 | 169 | 0 | 98 |
| Prometheus | 18 | 18 | 0 | 12 |
| Monitoring | 236 | 236 | 0 | 54 |
| Streaming | 236 | 236 | 0 | 54 |
| **Total** | **3765** | **3271** | **10** | **642** |

Total reported findings fell by 494 (13.1%); high/critical findings fell from 826 to 652 (21.1%); critical findings fell from 31 to 10 (67.7%). These are scanner finding counts, not unique CVEs or demonstrated exploitable flaws.

## Remediation and validation completed

- PostgreSQL: upgraded from 17.4 to 17.12 Bookworm pinned by digest, backed up both database volumes, verified row counts, index status, collations, and post-upgrade scheduled pipeline runs. CI integration tests passed.
- Kafka: rebuilt 4.4.0 from a pinned upstream base and upgraded specific Alpine packages. Findings 75 to 8; critical 1 to 0. Isolated delivery/recovery/reconciliation tests passed. The local named volume and all four recorded consumer group offsets were preserved. A cold-backup archive was verified; that alone is not a restore drill.
- SeaweedFS: upgraded from 4.58 to audited 4.59 pinned by digest, with 29 Alpine packages and 263 Go components recognized and zero vulnerabilities reported in the candidate scan. CI integration tests passed. The original volume was preserved; a verified cold backup and matching S3 object key/size/ETag inventory provide evidence of continuity. This is not a full restoration test or independent byte-by-byte verification of all live objects.
- Streaming/monitoring: Python dependency remediation and pip checks were performed. Remaining results are predominantly inherited base-image OS findings. Raw results are retained rather than suppressed.
- Local runtime: after storage maintenance both Airflow DAG schedules were restored; the archive consumer was restarted. The producer was intentionally kept stopped.


## Airflow follow-up review (2026-12-29)

The Airflow component was reviewed independently of the original
2026-12-28 snapshot.

- CI commit: `ea0def63f6ab7686062485094dce9f2868899c72`.
- Trivy version: 0.77.0.
- Vulnerability database updated: 2026-12-29 07:14:17 UTC.
- Report SHA-256: `35ead5574d3972d2358b75d88d57ad69b2600041e63f6d1d3ae76f76a0019130`.
- All six previously recognized scan targets were retained.
- Current Airflow inventory: 1945 findings, including 5 critical
  and 292 high.
- Three new HIGH findings affect `linux-libc-dev`
  version `6.12.121-1+deb13u0+dhi0`:
  - CVE-2026-146388
  - CVE-2026-157425
  - CVE-2026-157642
- Trivy reported no fixed version for these three findings.
- Grype 0.124.0 identified DHI Debian 13 on the local image and
  reported 551 findings, with no linux-libc-dev matches.
  This is supplemental evidence, not a scan of the identical CI
  image or proof that the vulnerabilities have been fixed.
- Grype does not match upstream kernel vulnerabilities against
  kernel-header packages by default. Docker recommends a scanner
  supporting its DHI advisory feed.
- Package-removal simulations encountered dependencies and held
  Python packages. No packages were forcibly removed.
- Previously reported finding no longer detected:
  `CVE-2026-157425` (linux-libc-dev, CRITICAL).
  Removed from the comparison snapshot so reappearance will
  require review. This is not evidence of remediation.

Decision: retain the three exact new findings as reviewed,
open findings for the local-development/portfolio scope.
Do not treat them as fixed or production-accepted.

Follow-up: review upstream updates during weekly audits and
assess the actual deployment host kernel separately.

References:

- https://docs.docker.com/dhi/how-to/scan/
- https://oss.anchore.com/docs/reference/grype/configuration/
- https://security-tracker.debian.org/tracker/CVE-2026-146388
- https://security-tracker.debian.org/tracker/CVE-2026-157425
- https://security-tracker.debian.org/tracker/CVE-2026-157642


## Follow-up review (2027-01-01)

I reviewed the new findings after the security audit failed. I kept the
regression gate unchanged and updated the affected images where supported
fixes were available.

Airflow changes:

- PyArrow 25.0.1 to 26.0.1.
- sudo to `1.9.16p2-3+deb13u9+dhi0`.
- linux-libc-dev to `6.12.124-1+deb13u0+dhi0`.
- libsqlite3-0 and sqlite3 to `3.46.1-7+deb13u2+dhi13`.

I tested the candidate locally. Airflow remained on 3.4.1, and pip check
passed in the Airflow, pipeline and dbt Python environments. The four
system package upgrades did not remove any packages in the APT simulation.
The updated local stack has not yet been tested with this candidate.

The CI report for commit `d7c0c841eeb5c336eab50b3cf9acdfeffde8fd5e`
used Trivy 0.77.0 with the vulnerability database updated on
2026-12-31 07:08:14 UTC. All previously recognized targets were retained.

| Component | Previous reviewed HIGH/CRITICAL | Latest HIGH/CRITICAL | New/changed identities | Old identities no longer reported |
| --- | ---: | ---: | ---: | ---: |
| Airflow | 297 | 187 | 67 | 177 |
| PostgreSQL | 135 | 136 | 1 | 0 |
| Monitoring | 54 | 55 | 1 | 0 |
| Streaming | 54 | 55 | 1 | 0 |

The initial January 1 Airflow scan had 283 HIGH/CRITICAL findings;
the latest scan has 187, including 3 critical. The PyArrow finding
(CVE-2026-111497) and the two new sudo findings (CVE-2026-155025 and
CVE-2026-155918) are no longer reported. Compared with the scan just
before the system package updates, the latest report has no additional
package/CVE/severity combinations when package version and path are
excluded, and 95 fewer findings by that comparison.

I reviewed the 67 exact Airflow additions: 52 previously reported
package/CVE/severity combinations changed to the updated package
versions, and 15 combinations were not in the previous reviewed
snapshot. Of those 15, 13 are HIGH linux-libc-dev findings:

- CVE-2026-157427, CVE-2026-157432, CVE-2026-157601
- CVE-2026-157765, CVE-2026-157770, CVE-2026-157771
- CVE-2026-157776, CVE-2026-157799, CVE-2026-157805
- CVE-2026-157831, CVE-2026-157841, CVE-2026-161615, CVE-2026-161618

The other two are CVE-2026-159452 in libsqlite3-0 and sqlite3.
The same CVE is the only new HIGH finding in PostgreSQL, Monitoring
and Streaming. Trivy reports no fixed version for these 70 new or
changed identities. DHI provides separate advisories; Trivy does not
read that advisory feed, so the SQLite finding is retained rather than
assumed fixed. I have not verified the DHI advisory outcome with a second
scanner for the new candidate.

The updated baseline retains these exact findings as open. Removed
identities include version changes and findings no longer reported;
their removal is not proof that every underlying CVE was fixed. The
other four component snapshots are unchanged. Report hashes, image
references, target coverage and the exact findings are in
`baseline.json`.

The remaining findings are still open and need review before production
use. The gate continues to fail on new or changed HIGH/CRITICAL findings.

References:

- https://arrow.apache.org/blog/2026/11/03/26.0.1-release/
- https://security-tracker.debian.org/tracker/CVE-2026-159452
- https://security-tracker.debian.org/tracker/source-package/sudo
- https://docs.docker.com/dhi/how-to/scan/

## Policy

The existing workflow still uses Trivy inventory mode and uploads full JSON, summary, and high/critical artifacts. The regression gate runs after artifact upload. It:

1. Requires the expected image reference and valid container report.
2. Requires package inventory on every recognized target and retains coverage for the previously recognized target identities. A missing target is a review event, even if the corresponding vulnerabilities disappear.
3. Fails on any increase in the count of an exact HIGH or CRITICAL finding identity relative to the baseline, including newly observed vulnerability IDs, upgraded severity, changed affected package version, target/package path changes, and excess duplicate findings.
4. Reports baseline findings no longer detected. Improvements do not silently change the tracked baseline.

A zero-vulnerability report is not proof of absence of all vulnerabilities. The baseline is **not** a risk acceptance list and the gate is **not** a guarantee that the current build has no vulnerabilities. A finding that remains in an old baseline can reappear without being treated as new; remove that entry through reviewed baseline maintenance once a fix is verified. A newly available fix for an otherwise identical finding does not automatically trip the gate; review the full regularly generated reports. New image references, changed scan coverage, and baseline adjustments require explicit review. Do not add blanket ignore rules or automatically regenerate a baseline to turn a failing job green.

## Residual risk register

Status for all items: open for review. Counts reflect the latest reviewed snapshot for each component. Proposed owner: repository maintainer. Suggested review cadence: every weekly audit and before any public or production deployment.

| Component | Outstanding high/critical | Follow-up |
| --- | ---: | --- |
| Airflow | 187 (3 critical) | Updated 3.4.1 image. One critical finding is in linux-libc-dev headers, one in libxml2 and one in openssh-client. Header findings do not establish vulnerability of the running host kernel. Evaluate official base refreshes or an isolated slim-image build with the required providers/auth manager; do not remove packages blindly. |
| PostgreSQL | 136 (4 critical) | OS findings include libsqlite3-0, libxml2 and zlib1g; the gosu binary also reports a Go standard-library critical finding. Review upstream fixes and actual code reachability rather than replacing the vendor privilege-drop binary without tests. |
| Kafka | 4 high | Remaining Java dependencies include lz4-java and snappy-java; track supported upstream updates and test compatibility. Separate JDK Java4Shell advisory CVE-2026-114938: local container CPU flags did not expose AVX-512 VBMI at verification time; reevaluate on every deployment target and update the JDK when supported. |
| Grafana | 98 high | Latest audited 13.4.1; findings predominantly in bundled Go plugin binaries and Alpine packages. Track upstream image updates and review active plugin exposure. |
| Prometheus | 12 high | Retain 3.13.7 LTS for now; monitor fixes from the LTS branch and review Go binary dependency findings. |
| Streaming / Monitoring | 55 high each | Track upstream Python base OS fixes. Trivy reports setuptools 70.3.0 via Python SBOM metadata; local checks found no such installed or vendored setuptools code in the checked environments. Treat this as a suspected metadata-only result pending scanner/vendor confirmation, not a blanket exemption. |
| SeaweedFS | 0 | Continue scheduled scanning and storage recovery drills. |

Before production, reassess these findings against the target threat model, exposure, secrets/IAM, TLS/authentication, network isolation, host/kernel patching, recovery drills, and deployment-specific controls. Critical/high findings still unresolved are a production release blocker until formally remediated or accepted by the responsible security owner.

## Gate operation

Run the unit tests:

```sh
python -m unittest discover -s tests -p test_security_gate.py
```

Check a Trivy report:

```sh
python security/check_gate.py --baseline security/baseline.json --component seaweedfs --report /path/to/vulnerabilities.json
```

Exit codes: 0 = no regression relative to the baseline; 1 = new/changed high or critical findings; 2 = unexpected image, malformed input, or incomplete coverage. The complete CI scan reports remain available as artifacts. Configure branch protection/required status checks and review responsibility separately if repository enforcement is required; a failing job alone does not prevent every direct push or merge.

When updating the baseline, record the scan provenance, exact findings and the reason for each accepted or removed item in a reviewed change. Rebuild and retest the affected image before deployment. Do not commit backups, secrets, or raw local data.
