"""Run the strict release audit with temporary, version-specific maintenance allowances."""

from datetime import date, datetime, timezone
import json
import subprocess
import sys


EXPIRES_AFTER = date(2027, 1, 5)
MAINTENANCE_ALLOWANCES = {
    ("RUSTSEC-2026-0543", "chrono", "0.4.45"),
    ("RUSTSEC-2026-0542", "humantime", "2.4.0"),
}
CRATES_IO = "registry+https://github.com/rust-lang/crates.io-index"


def check_report(report, status, today):
    """Accept a complete strict audit, allowing only the listed maintenance warnings."""
    settings = report["settings"]
    if (
        settings["ignore"] != ["RUSTSEC-2025-0141"]
        or settings["target_arch"]
        or settings["target_os"]
        or settings["severity"] is not None
        or set(settings["informational_warnings"]) != {"unmaintained", "unsound", "notice"}
    ):
        raise ValueError("unexpected audit settings")

    vulnerabilities = report["vulnerabilities"]
    if vulnerabilities["found"] or vulnerabilities["count"] or vulnerabilities["list"]:
        raise ValueError("the audit reported a vulnerability")

    allowed = []
    for category, warnings in report["warnings"].items():
        for warning in warnings:
            package = warning["package"]
            advisory = warning.get("advisory") or {}
            key = (advisory.get("id"), package["name"], package["version"])
            if (
                today > EXPIRES_AFTER
                or category != "unmaintained"
                or warning["kind"] != "unmaintained"
                or advisory.get("informational") != "unmaintained"
                or package["source"] != CRATES_IO
                or key not in MAINTENANCE_ALLOWANCES
            ):
                raise ValueError(f"the audit reported an unapproved {category} warning for {package['name']}")
            allowed.append(key)

    expected_status = 1 if allowed else 0
    if status != expected_status:
        raise ValueError(f"unexpected cargo audit exit status {status}")
    return allowed


if __name__ == "__main__":
    audit = subprocess.run(
        ["cargo", "audit", "--deny", "warnings", "--ignore", "RUSTSEC-2025-0141", "--json"],
        stdout=subprocess.PIPE,
        text=True,
        check=False,
    )
    try:
        allowed = check_report(json.loads(audit.stdout), audit.returncode, datetime.now(timezone.utc).date())
    except (KeyError, TypeError, ValueError) as error:
        print(audit.stdout, file=sys.stderr, end="")
        sys.exit(f"Dependency audit rejected: {error}")

    print("Dependency audit passed with no reported vulnerabilities")
    for advisory, package, version in allowed:
        print(f"{advisory}: {package} {version} maintenance allowance through {EXPIRES_AFTER} UTC")
