"""Fail closed on new HIGH/CRITICAL Trivy findings or lost scan coverage."""
import argparse
import json
import sys
from collections import Counter
from pathlib import Path

SEVERITIES = {"UNKNOWN", "LOW", "MEDIUM", "HIGH", "CRITICAL"}
BLOCKING = {"HIGH", "CRITICAL"}


def required_text(record, key):
    value = record.get(key)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"Missing or invalid field: {key}")
    return value


def report_inventory(report):
    if report.get("SchemaVersion") != 2 or report.get("ArtifactType") != "container_image":
        raise ValueError("Expected a Trivy schema-2 container image report")
    image = required_text(report, "ArtifactName")
    results = report.get("Results")
    if not isinstance(results, list) or not results:
        raise ValueError("No recognized scan targets")
    targets = set()
    findings = Counter()
    all_severities = Counter()
    for result in results:
        target_class = required_text(result, "Class")
        target_type = required_text(result, "Type")
        name = required_text(result, "Target")
        # OS target labels include mutable image/distro strings; class/type
        # identify OS coverage, while language targets retain their paths.
        target = (target_class, target_type, "OS" if target_class == "os-pkgs" else name)
        packages = result.get("Packages")
        if not isinstance(packages, list) or not packages:
            raise ValueError(f"Missing package inventory for target {target!r}")
        targets.add(target)
        vulnerabilities = result.get("Vulnerabilities")
        if vulnerabilities is None:
            vulnerabilities = []
        if not isinstance(vulnerabilities, list):
            raise ValueError("Invalid Vulnerabilities list")
        for vuln in vulnerabilities:
            severity = required_text(vuln, "Severity")
            if severity not in SEVERITIES:
                raise ValueError(f"Unknown severity value: {severity!r}")
            all_severities[severity] += 1
            if severity not in BLOCKING:
                continue
            path = vuln.get("PkgPath") or ""
            if not isinstance(path, str):
                raise ValueError("Invalid PkgPath")
            key = target + (
                required_text(vuln, "PkgName"),
                required_text(vuln, "InstalledVersion"),
                required_text(vuln, "VulnerabilityID"),
                path,
                severity,
            )
            findings[key] += 1
    return image, targets, findings, all_severities


def baseline_inventory(entry):
    image = required_text(entry, "image")
    targets = set()
    for row in entry["targets"]:
        if not isinstance(row, list) or len(row) != 3 or not all(isinstance(v, str) and v for v in row):
            raise ValueError("Invalid baseline target")
        targets.add(tuple(row))
    if not targets:
        raise ValueError("Baseline has no scan targets")
    findings = Counter()
    for row in entry["findings"]:
        key = row["key"]
        count = row["count"]
        if (not isinstance(key, list) or len(key) != 8
                or not all(isinstance(v, str) for v in key)
                or key[-1] not in BLOCKING or tuple(key[:3]) not in targets
                or type(count) is not int or count < 1 or tuple(key) in findings):
            raise ValueError("Invalid or duplicate baseline finding")
        findings[tuple(key)] = count
    return image, targets, findings


def evaluate(entry, report):
    expected_image, expected_targets, known = baseline_inventory(entry)
    actual_image, actual_targets, current, severities = report_inventory(report)
    if actual_image != expected_image:
        raise ValueError(f"Image reference changed: expected {expected_image!r}, got {actual_image!r}")
    missing = expected_targets - actual_targets
    if missing:
        raise ValueError(f"Previously scanned targets missing; review required: {sorted(missing)!r}")
    return current - known, known - current, current, severities, actual_targets - expected_targets


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", required=True, type=Path)
    parser.add_argument("--component", required=True)
    parser.add_argument("--report", required=True, type=Path)
    args = parser.parse_args()
    try:
        baseline = json.loads(args.baseline.read_text(encoding="utf-8"))
        if baseline.get("schema_version") != 1:
            raise ValueError("Unsupported baseline schema")
        entry = baseline["components"][args.component]
        report = json.loads(args.report.read_text(encoding="utf-8"))
        new, absent, current, severities, extra = evaluate(entry, report)
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as exc:
        print(f"FAIL: Security gate input/coverage validation: {exc}", file=sys.stderr)
        return 2

    print(f"Security gate: {args.component}")
    print(f"  Current HIGH/CRITICAL: {sum(current.values())}")
    print(f"  New or changed HIGH/CRITICAL: {sum(new.values())}")
    print(f"  Baseline findings no longer reported: {sum(absent.values())}")
    print(f"  All severities: {dict(sorted(severities.items()))}")
    if extra:
        print(f"  Additional recognized targets: {sorted(extra)!r}")
    for key, count in sorted(new.items()):
        print("NEW: " + json.dumps({"key": key, "count": count}, ensure_ascii=True))
    if new:
        print("FAIL: New or changed HIGH/CRITICAL findings require review.")
        return 1
    print("PASS: No new HIGH/CRITICAL findings relative to reviewed snapshot; known findings remain open.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
