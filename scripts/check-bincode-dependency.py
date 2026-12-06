"""Validate the complete locked reverse graph for the bincode allowance."""

from pathlib import Path
import sys
import tomllib


CRATES_IO = "registry+https://github.com/rust-lang/crates.io-index"
ROOT = "shard-telemetry"
APPROVED = {
    "bincode": ("2.0.1", {"cfgrammar", "lrlex", "lrpar", "lrtable", "packedvec", "sparsevec", "vob"}),
    "cfgrammar": ("0.14.2", {"lrlex", "lrpar", "lrtable", "promql-parser"}),
    "lrlex": ("0.14.2", {"promql-parser"}),
    "lrpar": ("0.14.2", {"lrlex", "promql-parser"}),
    "lrtable": ("0.14.2", {"lrpar"}),
    "packedvec": ("1.2.5", {"lrpar", "sparsevec"}),
    "promql-parser": ("0.11.0", {ROOT}),
    ROOT: (None, set()),
    "sparsevec": ("0.2.2", {"lrtable"}),
    "vob": ("3.0.6", {"cfgrammar", "lrpar", "lrtable", "sparsevec"}),
}


def check_graph(packages):
    """Require one approved package identity per node and exactly the approved parent edges."""
    references = {}
    parents = {name: set() for name in APPROVED}
    for package in packages:
        name = package["name"]
        if name not in APPROVED:
            continue
        version = package["version"]
        source = package.get("source")
        approved_version, _ = APPROVED[name]
        if name in references or source != (None if name == ROOT else CRATES_IO):
            raise ValueError(f"unexpected locked identity for {name} {version}")
        if name != ROOT and version != approved_version:
            raise ValueError(f"unexpected locked version for {name}: {version}")

        references[name] = {name, f"{name} {version}"}
        if source is not None:
            references[name].add(f"{name} {version} ({source})")

    if references.keys() != APPROVED.keys():
        raise ValueError(f"missing locked packages: {sorted(APPROVED.keys() - references.keys())}")

    for package in packages:
        for dependency in package.get("dependencies", []):
            name = dependency.partition(" ")[0]
            if name in references:
                if dependency not in references[name]:
                    raise ValueError(f"unexpected dependency reference: {dependency}")
                parents[name].add(package["name"])

    for name, (_, expected) in APPROVED.items():
        if parents[name] != expected:
            raise ValueError(f"unexpected parents for {name}: {sorted(parents[name])}; expected {sorted(expected)}")


if __name__ == "__main__":
    try:
        with Path("Cargo.lock").open("rb") as lockfile:
            check_graph(tomllib.load(lockfile)["package"])
    except (KeyError, OSError, TypeError, ValueError) as error:
        sys.exit(f"RUSTSEC-2025-0141 dependency graph rejected: {error}")
