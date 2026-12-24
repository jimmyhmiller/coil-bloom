"""Enumerate bounded omissions using the AND/OR graph emitted by compiled guest rules."""
import argparse
from collections import defaultdict
from dataclasses import dataclass
from functools import cache
from itertools import combinations
import json
from pathlib import Path
import subprocess
import sys

LAST_OMISSION_TICK = 2


def members(mask):
    while mask:
        flag = mask & -mask
        yield flag.bit_length() - 1
        mask ^= flag


@dataclass(frozen=True)
class Rule:
    line: int
    column: int
    head: int
    body: int
    active: bool


@dataclass(frozen=True)
class Program:
    # A tick of -1 denotes an always-present fact, and -2 a derived atom.
    atoms: dict
    rules: tuple
    property_line: int
    property_column: int
    deadline: int
    target: int
    trigger: int

    @property
    def deliveries(self):
        return {id: tick for id, (tick, _) in self.atoms.items() if tick >= 0}

    def name(self, id):
        return self.atoms[id][1]

    def assertion(self):
        return {
            "line": self.property_line, "column": self.property_column,
            "deadline": self.deadline, "when": self.name(self.trigger),
            "require": self.name(self.target),
        }


def execute(binary, guest, deliveries, tick):
    return subprocess.check_output([binary, guest, str(deliveries), str(tick)], text=True)


def read_trace(output):
    lines = output.splitlines()
    tag, reached, failed = lines[0].split()
    assert tag == "result" and failed in ("0", "1")
    tag, line, col, deadline, target, trigger = lines[1].split()
    assert tag == "property"
    atoms, rules = {}, []
    for record in lines[2:]:
        tag, *fields = record.split()
        if tag == "atom":
            id, tick, name = fields
            assert int(id) not in atoms
            atoms[int(id)] = int(tick), name
        else:
            assert tag == "rule"
            rule_line, rule_column, head, body, active = map(int, fields)
            rules.append(Rule(rule_line, rule_column, head, body, bool(active)))
    program = Program(atoms, tuple(rules), int(line), int(col), int(deadline), int(target), int(trigger))
    return int(reached), bool(int(failed)), program


def debug_run(trace, plain, guest, deliveries, tick):
    output = execute(trace, guest, deliveries, tick)
    reached, failed, program = read_trace(output)
    assert execute(plain, guest, deliveries, tick) == output.splitlines(keepends=True)[0]
    # Compare the executable against independent saturation over the compiler's rule records.
    reference = sum(1 << id for id, (at, _) in program.atoms.items()
                    if at == -1 or (0 <= at <= tick and deliveries & (1 << id)))
    while True:
        previous = reference
        for rule in program.rules:
            if reference & rule.body == rule.body:
                reference |= 1 << rule.head
        if reference == previous:
            break
    assert reached == reference
    for rule in program.rules:
        assert rule.active == (reached & rule.body == rule.body)
    expected_violation = tick == program.deadline and reference & (1 << program.trigger) and not (
        reference & (1 << program.target)
    )
    assert failed == bool(expected_violation)
    return reached, failed, program


def surviving_target(program, healthy, omitted):
    alternatives = defaultdict(list)
    for rule in program.rules:
        if rule.active:
            alternatives[rule.head].append(tuple(members(rule.body)))

    @cache
    def survives(id):
        if not healthy & (1 << id):
            return False
        if program.atoms[id][0] != -2:
            return id not in omitted
        return any(all(survives(premise) for premise in body) for body in alternatives[id])

    return survives(program.target)


def scheduled_trace(trace, plain, guest, program, omitted):
    deliveries = sum(1 << id for id in program.deliveries if id not in omitted)
    events = []
    failed = False
    # Read one tick after the property to check that a late input cannot repair its verdict.
    for tick in range(program.deadline + 2):
        reached, violation, current = debug_run(trace, plain, guest, deliveries, tick)
        events.append({
            "tick": tick,
            "delivered": [program.name(id) for id, at in program.deliveries.items()
                          if at == tick and id not in omitted],
            "omitted": [program.name(id) for id in sorted(omitted) if program.deliveries[id] == tick],
            "facts": [program.name(id) for id in members(reached)],
            "active_rule_lines": [rule.line for rule in current.rules if rule.active],
            "violation": violation,
        })
        failed |= violation
    return {
        "guest": guest, "omissions": [program.name(id) for id in sorted(omitted)],
        "property": program.assertion(),
        "events": events, "violation": failed,
    }


def campaign(trace, plain, guest):
    # The compiler describes the input universe and the assertion. Pick up facts
    # at that guest's deadline so the graph contains exactly the healthy witnesses.
    _, _, metadata = read_trace(execute(trace, guest, 0, 0))
    all_inputs = sum(1 << id for id in metadata.deliveries)
    healthy, failed, program = debug_run(trace, plain, guest, all_inputs, metadata.deadline)
    assert not failed and healthy & (1 << program.target) and healthy & (1 << program.trigger)
    assert LAST_OMISSION_TICK < program.deadline < 32

    eligible = [id for id, tick in program.deliveries.items() if tick <= LAST_OMISSION_TICK]
    observations = []
    for size in range(3):
        for ids in combinations(eligible, size):
            omitted = frozenset(ids)
            loses_target = not surviving_target(program, healthy, omitted)
            # Run candidates first in a real search. This small fixture also checks
            # every rejected mask to audit pruning and traced/plain equivalence.
            observations.append((loses_target, omitted))
    observations.sort(key=lambda row: (not row[0], len(row[1]), sorted(row[1])))

    runs = []
    for candidate, omitted in observations:
        replay = scheduled_trace(trace, plain, guest, program, omitted)
        target_survives = program.name(program.target) in replay["events"][program.deadline]["facts"]
        assert candidate == (not target_survives)
        if replay["violation"]:
            assert candidate
        runs.append((candidate, replay))
    summaries = []
    for budget in (1, 2):
        selected = [(probe, replay) for probe, replay in runs if len(replay["omissions"]) <= budget]
        summaries.append({
            "omission_budget": budget,
            "guided_candidates": sum(probe for probe, _ in selected),
            "exhaustive_schedules": len(selected),
            "violations": [replay for _, replay in selected if replay["violation"]],
        })

    alternatives = defaultdict(list)
    for rule in program.rules:
        if rule.active:
            alternatives[program.name(rule.head)].append({
                "line": rule.line, "column": rule.column,
                "all_of": [program.name(id) for id in members(rule.body)],
            })
    return {
        "guest": guest, "deadline": program.deadline, "omissions_end_at": LAST_OMISSION_TICK,
        "property": program.assertion(),
        "omittable": [program.name(id) for id in eligible],
        "healthy_derivations": dict(alternatives),
        "bounds": summaries,
    }


def check(trace, plain):
    broken = campaign(trace, plain, "broken")
    fixed = campaign(trace, plain, "fixed")
    assert [len(bound["violations"]) for bound in broken["bounds"]] == [4, 18]
    assert [len(bound["violations"]) for bound in fixed["bounds"]] == [0, 12]
    quorum_edges = fixed["healthy_derivations"]["quorum(job)"]
    pairs = {frozenset(edge["all_of"]) for edge in quorum_edges}
    assert len(quorum_edges) == 3
    assert pairs == set(map(frozenset, combinations(("ack(a)", "ack(b)", "ack(c)"), 2)))
    for report in (broken, fixed):
        for bound in report["bounds"]:
            print(
                f"{report['guest']} budget {bound['omission_budget']}: "
                f"{len(bound['violations'])}/{bound['exhaustive_schedules']} violations",
                file=sys.stderr,
            )
    return {"programs": [broken, fixed]}


def main():
    if not __debug__:
        raise RuntimeError("verification requires Python assertions")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("trace", type=Path)
    parser.add_argument("plain", type=Path)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--check", action="store_true")
    group.add_argument("--replay", type=Path)
    args = parser.parse_args()
    trace, plain = args.trace.resolve(), args.plain.resolve()
    if args.check:
        result = check(trace, plain)
    else:
        recorded = json.loads(args.replay.read_text())
        guest = recorded["guest"]
        _, _, program = read_trace(execute(trace, guest, 0, 0))
        eligible = {program.name(id): id for id, at in program.deliveries.items() if at <= LAST_OMISSION_TICK}
        omitted = frozenset(eligible[name] for name in recorded["omissions"])
        result = scheduled_trace(trace, plain, guest, program, omitted)
        assert result == recorded, "replay diverged from the recorded trace"
    print(json.dumps(result, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
