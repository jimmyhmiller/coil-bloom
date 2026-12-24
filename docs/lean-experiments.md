# Optional Lean experiments

`./dev lean` runs the default guest checks plus the preserved Lean experiments.
The optional gate stops on a Lean warning, missing axiom report, or forbidden axiom. The only allowed axioms are Lean's foundational
`propext`, `Classical.choice` and `Quot.sound`. The actual report for each theorem
is retained. A placeholder producing `sorryAx` or an unapproved application axiom in an
exported theorem’s closure fails the gate even if a source file suppresses a warning.

| Property | Machine theorem | Relation to execution | Assumptions and boundary |
| --- | --- | --- | --- |
| A declared finite merge implements a lawful join | `Bloom.bottom_le`, `join_upper_left`, `join_upper_right`, `join_least`, `join_monotone_left` over `Laws` | An independent parser compares both compiled outputs against the source for every carrier pair, the bottom, and the carrier size. Lean reconstructs total `Fin n` operations from the release outputs and checks their ACI/bottom laws with kernel `decide`. | Exact for the two registered finite pure join surfaces under deterministic compiled evaluation and faithful output collection. Coil, lang-kit, CLI, printing and the Python checker are trusted. |
| A finite received list can be replayed, with adjacent swaps and duplicate insertions preserving the fold | `Bloom.replay_idempotent`, `swap_next`, `duplicate_next`; guest-specific `Permissions.replay`, `Diamond.replay` | Lean models the fold equation. The emitted `merge-all` starts at bottom, updates by `join` and returns the accumulator. Reference tests cover empty inputs and every triple on the finite carriers. | Fold correspondence for arbitrary lengths is a code-inspection obligation today. There is no audited Coil-loop refinement yet. Observing all carrier pairs validates the primitive table, while finite fold tests serve as regressions. |
| A voted-for value persists across an abstract vote history whose term stays unchanged, and two candidates with assigned same-term majorities must agree | `history_term_nondecreasing`, `history_preserves_vote`, `same_term_declines_conflict`, `pair_intersects`, `unique_candidate` | Lean has a pure vote model and an abstract durable assignment. A native kernel with signed 64-bit term/index fields is checked against an independent reference on branch classes and boundary representatives. Real voters exercise persist-before-response and restart behavior. | Closed fixed three-member configuration, unique members, non-Byzantine votes, sound tail comparison, and one durable assignment per voter per term. Reachable histories, the ideal transport/persistence relation, and Lean-to-Coil refinement remain open. No fairness is used in these lemmas. |

The proof sources and gate remain available for reproducing the prior work. The
rule-level verification path is described in [Verification workflow](proof-workflow.md).
