"""Require an axiom report for every theorem exposed by the proof gate."""
import re
import sys
from pathlib import Path

EXPECTED = {
    *(f"Bloom.{name}" for name in (
        "bottom_le", "join_upper_left", "join_upper_right", "join_least", "join_monotone_left",
        "mergeFrom_join", "replay_idempotent", "swap_next", "duplicate_next",
    )),
    *(f"Bloom.Election.{name}" for name in (
        "pair_intersects", "unique_candidate", "same_term_retains_vote", "same_term_declines_conflict",
        "term_nondecreasing", "retain_in_unchanged_term", "history_term_nondecreasing",
        "history_preserves_vote",
    )),
    "Permissions.laws", "Permissions.replay", "Diamond.laws", "Diamond.replay",
}
ALLOWED = {"propext", "Classical.choice", "Quot.sound"}


def main():
    checked = set()
    for file in sys.argv[1:]:
        for line in Path(file).read_text().splitlines():
            if not line:
                continue
            report = re.fullmatch(r"'([^']+)' (does not depend on any axioms|depends on axioms: \[(.*)\])", line)
            if report is None:
                raise ValueError(f"unrecognized Lean output in {file}: {line}")
            theorem, _, axioms = report.groups()
            if theorem in checked:
                raise ValueError(f"duplicate theorem report for {theorem}")
            checked.add(theorem)
            unexpected = set(axioms.split(", ") if axioms else ()) - ALLOWED
            if unexpected:
                raise ValueError(f"{theorem} depends on forbidden axioms {sorted(unexpected)}")
    if checked != EXPECTED:
        raise ValueError(f"axiom report mismatch: missing {EXPECTED - checked}, extra {checked - EXPECTED}")
    print(f"Checked {len(checked)} theorem axiom reports")


if __name__ == "__main__":
    main()
