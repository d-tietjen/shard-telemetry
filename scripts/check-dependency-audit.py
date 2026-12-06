"""Run the release dependency checks with version-specific maintenance allowances."""

from datetime import date, datetime, timezone
import json
from pathlib import Path
import subprocess
import sys
from tempfile import NamedTemporaryFile


EXPIRES_AFTER = date(2027, 1, 5)
MAINTENANCE_ALLOWANCES = {
    ("RUSTSEC-2025-0141", "bincode", "2.0.1"),
    ("RUSTSEC-2026-0543", "chrono", "0.4.45"),
    ("RUSTSEC-2026-0542", "humantime", "2.4.0"),
}
CRATES_IO = "registry+https://github.com/rust-lang/crates.io-index"


def check_report(report, status, today):
    """Accept a complete strict audit, allowing only the listed maintenance warnings."""
    settings = report["settings"]
    if (
        settings["ignore"]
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


def run_cargo_deny(allowed):
    """Apply the workspace chrono allowance only after today's exact audit accepts it."""
    if ("RUSTSEC-2026-0543", "chrono", "0.4.45") not in allowed:
        return subprocess.run(["cargo", "deny", "--locked", "check"], check=False).returncode

    config = Path("deny.toml").read_text(encoding="utf-8")
    header = "[advisories]\n"
    if config.count(header) != 1:
        sys.exit("Expected one [advisories] table in deny.toml")

    # Cargo Deny 0.20.2 supports an advisory ID but provides no date or version bound.
    allowance = 'ignore = [{ id = "RUSTSEC-2026-0543", reason = "Exact chrono maintenance warning approved by the paired audit" }]\n'
    with NamedTemporaryFile(mode="w", encoding="utf-8", suffix=".toml") as temporary:
        temporary.write(config.replace(header, header + allowance, 1))
        temporary.flush()
        return subprocess.run(
            ["cargo", "deny", "--locked", "--config", temporary.name, "check"], check=False
        ).returncode


if __name__ == "__main__":
    guard = subprocess.run(["scripts/check-advisory-exceptions.sh"], check=False)
    if guard.returncode:
        sys.exit(guard.returncode)

    audit = subprocess.run(
        ["cargo", "audit", "--deny", "warnings", "--json"],
        stdout=subprocess.PIPE,
        text=True,
        check=False,
    )
    try:
        allowed = check_report(json.loads(audit.stdout), audit.returncode, datetime.now(timezone.utc).date())
    except (KeyError, TypeError, ValueError) as error:
        print(audit.stdout, file=sys.stderr, end="")
        sys.exit(f"Dependency audit rejected: {error}")

    print("Dependency audit passed with no reported vulnerabilities", flush=True)
    for advisory, package, version in allowed:
        print(f"{advisory}: {package} {version} maintenance allowance through {EXPIRES_AFTER} UTC", flush=True)
    sys.exit(run_cargo_deny(allowed))
