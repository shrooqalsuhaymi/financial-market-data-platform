import copy
import importlib.util
import unittest
from pathlib import Path

GATE_PATH = Path(__file__).resolve().parents[1] / "security" / "check_gate.py"
spec = importlib.util.spec_from_file_location("market_security_gate", GATE_PATH)
gate = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gate)


def report(vulns):
    return {"SchemaVersion": 2, "ArtifactType": "container_image", "ArtifactName": "example:1",
            "Results": [{"Class": "os-pkgs", "Type": "alpine", "Target": "example:1 (alpine)",
                         "Packages": [{"Name": "lib", "Version": "1"}], "Vulnerabilities": vulns}]}


KNOWN = {"PkgName": "lib", "InstalledVersion": "1", "VulnerabilityID": "CVE-example", "Severity": "HIGH"}


def baseline(data):
    image, targets, findings, _ = gate.report_inventory(data)
    return {"image": image, "targets": [list(t) for t in sorted(targets)],
            "findings": [{"key": list(k), "count": n} for k, n in sorted(findings.items())]}


class SecurityGateTests(unittest.TestCase):
    def setUp(self):
        self.baseline = baseline(report([KNOWN]))

    def test_known_finding(self):
        self.assertFalse(gate.evaluate(self.baseline, report([KNOWN]))[0])

    def test_new_critical_fails(self):
        new = dict(KNOWN, VulnerabilityID="CVE-new", Severity="CRITICAL")
        self.assertEqual(sum(gate.evaluate(self.baseline, report([KNOWN, new]))[0].values()), 1)

    def test_severity_increase_fails(self):
        self.assertTrue(gate.evaluate(self.baseline, report([dict(KNOWN, Severity="CRITICAL")]))[0])

    def test_changed_affected_version_fails(self):
        self.assertTrue(gate.evaluate(self.baseline, report([dict(KNOWN, InstalledVersion="2")]))[0])

    def test_duplicate_increase_fails(self):
        self.assertEqual(sum(gate.evaluate(self.baseline, report([KNOWN, KNOWN]))[0].values()), 1)

    def test_resolved_finding_passes(self):
        result = gate.evaluate(self.baseline, report([]))
        self.assertFalse(result[0])
        self.assertEqual(sum(result[1].values()), 1)

    def test_zero_baseline_rejects_first_high(self):
        self.assertTrue(gate.evaluate(baseline(report([])), report([KNOWN]))[0])

    def test_empty_coverage_fails(self):
        data = report([])
        data["Results"] = []
        with self.assertRaises(ValueError):
            gate.evaluate(self.baseline, data)

    def test_missing_target_fails(self):
        data = report([])
        data["Results"][0]["Type"] = "debian"
        with self.assertRaises(ValueError):
            gate.evaluate(self.baseline, data)

    def test_no_package_inventory_fails(self):
        data = report([])
        del data["Results"][0]["Packages"]
        with self.assertRaises(ValueError):
            gate.evaluate(self.baseline, data)

    def test_image_change_fails(self):
        data = report([])
        data["ArtifactName"] = "example:2"
        with self.assertRaises(ValueError):
            gate.evaluate(self.baseline, data)

    def test_trivy_zero_findings_without_vulnerability_key_passes(self):
        data = report([])
        del data["Results"][0]["Vulnerabilities"]
        self.assertFalse(gate.evaluate(baseline(report([])), data)[0])


if __name__ == "__main__":
    unittest.main()
