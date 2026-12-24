import Std

namespace Bloom.Election

abbrev Node := Fin 3

theorem pair_intersects : ∀ a b c d : Node, a ≠ b → c ≠ d →
    a = c ∨ a = d ∨ b = c ∨ b = d := by decide

/-- A fixed-term record of who each voter durably promised to vote for. -/
def Supported (vote : Node → Option Node) (candidate : Node) : Prop :=
  ∃ a b, a ≠ b ∧ vote a = some candidate ∧ vote b = some candidate

theorem unique_candidate (vote : Node → Option Node) (x y : Node)
    (hx : Supported vote x) (hy : Supported vote y) : x = y := by
  obtain ⟨a, b, hab, hax, hbx⟩ := hx
  obtain ⟨c, d, hcd, hcy, hdy⟩ := hy
  rcases pair_intersects a b c d hab hcd with h | h | h | h
  · exact Option.some.inj (hax.symm.trans (h ▸ hcy))
  · exact Option.some.inj (hax.symm.trans (h ▸ hdy))
  · exact Option.some.inj (hbx.symm.trans (h ▸ hcy))
  · exact Option.some.inj (hbx.symm.trans (h ▸ hdy))

structure HardState where
  term : Nat
  votedFor : Option Node

structure Request where
  term : Nat
  candidate : Node
  fresh : Bool

def decideVote (state : HardState) (request : Request) : HardState × Bool :=
  if request.term < state.term then (state, false)
  else
    let prior := if request.term > state.term then none else state.votedFor
    if request.fresh = true ∧ (prior = none ∨ prior = some request.candidate) then
      (⟨request.term, some request.candidate⟩, true)
    else (⟨request.term, prior⟩, false)

theorem same_term_retains_vote (state : HardState) (request : Request) (voter : Node)
    (ht : request.term = state.term) (hv : state.votedFor = some voter) :
    (decideVote state request).1.votedFor = some voter := by
  simp only [decideVote, ht, Nat.lt_irrefl, gt_iff_lt, ↓reduceIte, hv,
    reduceCtorEq, false_or, Option.some.injEq]
  split
  · rename_i h
    rw [h.2]
  · rfl

theorem same_term_declines_conflict (state : HardState) (request : Request) (voter : Node)
    (ht : request.term = state.term) (hv : state.votedFor = some voter)
    (hne : voter ≠ request.candidate) : (decideVote state request).2 = false := by
  simp [decideVote, ht, hv, hne]

theorem term_nondecreasing (state : HardState) (request : Request) :
    state.term ≤ (decideVote state request).1.term := by
  by_cases hlt : request.term < state.term
  · simp only [decideVote, ite_eq_left hlt, Nat.le_refl]
  · simp only [decideVote, ite_eq_right hlt]
    split <;> split <;> exact Nat.le_of_not_gt hlt

theorem retain_in_unchanged_term (state : HardState) (request : Request) (voter : Node)
    (ht : (decideVote state request).1.term = state.term) (hv : state.votedFor = some voter) :
    (decideVote state request).1.votedFor = some voter := by
  by_cases hlt : request.term < state.term
  · simpa only [decideVote, ite_eq_left hlt] using hv
  · have hreq : (decideVote state request).1.term = request.term := by
      simp only [decideVote, ite_eq_right hlt]
      split <;> split <;> rfl
    exact same_term_retains_vote state request voter (hreq.symm.trans ht) hv

def runVotes : HardState → List Request → HardState
  | state, [] => state
  | state, request :: rest => runVotes (decideVote state request).1 rest

theorem history_term_nondecreasing (state : HardState) (requests : List Request) :
    state.term ≤ (runVotes state requests).term := by
  induction requests generalizing state with
  | nil => exact Nat.le_refl _
  | cons request rest ih =>
    exact Nat.le_trans (term_nondecreasing state request) (ih (decideVote state request).1)

theorem history_preserves_vote (state : HardState) (requests : List Request) (voter : Node)
    (ht : (runVotes state requests).term = state.term) (hv : state.votedFor = some voter) :
    (runVotes state requests).votedFor = some voter := by
  induction requests generalizing state with
  | nil => exact hv
  | cons request rest ih =>
    let next := (decideVote state request).1
    have hn : next.term = state.term :=
      Nat.le_antisymm (ht ▸ history_term_nondecreasing next rest) (term_nondecreasing state request)
    exact ih next (ht.trans hn.symm) (retain_in_unchanged_term state request voter hn hv)

#print axioms Bloom.Election.term_nondecreasing
#print axioms Bloom.Election.retain_in_unchanged_term
#print axioms Bloom.Election.history_term_nondecreasing
#print axioms Bloom.Election.history_preserves_vote
#print axioms Bloom.Election.same_term_retains_vote
#print axioms Bloom.Election.same_term_declines_conflict
#print axioms Bloom.Election.pair_intersects
#print axioms Bloom.Election.unique_candidate

end Bloom.Election
