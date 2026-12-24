import Std

namespace Bloom

structure Laws {α : Type} (bottom : α) (join : α → α → α) : Prop where
  leftId : ∀ x, join bottom x = x
  assoc : ∀ x y z, join (join x y) z = join x (join y z)
  comm : ∀ x y, join x y = join y x
  idem : ∀ x, join x x = x

variable {α : Type} {bottom : α} {join : α → α → α}

def Below (join : α → α → α) (a b : α) : Prop := join a b = b

theorem bottom_le (laws : Laws bottom join) (a : α) : Below join bottom a :=
  laws.leftId a

theorem join_upper_left (laws : Laws bottom join) (a b : α) :
    Below join a (join a b) := by
  unfold Below
  rw [← laws.assoc, laws.idem]

theorem join_upper_right (laws : Laws bottom join) (a b : α) :
    Below join b (join a b) := by
  rw [laws.comm a b]
  exact join_upper_left laws b a

theorem join_least (laws : Laws bottom join) {a b c : α}
    (ha : Below join a c) (hb : Below join b c) : Below join (join a b) c := by
  unfold Below at *
  rw [laws.assoc, hb, ha]

theorem join_monotone_left (laws : Laws bottom join) {a b : α}
    (hle : Below join a b) (c : α) : Below join (join a c) (join b c) := by
  unfold Below at *
  rw [laws.assoc, ← laws.assoc c b c, laws.comm c b, laws.assoc b c c, laws.idem,
      ← laws.assoc a b c, hle]

def mergeFrom (join : α → α → α) (state : α) : List α → α
  | [] => state
  | next :: inputs => mergeFrom join (join state next) inputs

def merge (bottom : α) (join : α → α → α) (inputs : List α) : α :=
  mergeFrom join bottom inputs

theorem mergeFrom_join (laws : Laws bottom join) (a b : α) (inputs : List α) :
    mergeFrom join (join a b) inputs = join a (mergeFrom join b inputs) := by
  induction inputs generalizing b with
  | nil => rfl
  | cons next rest ih =>
    simp only [mergeFrom, laws.assoc a b next, ih]

theorem replay_idempotent (laws : Laws bottom join) (inputs : List α) :
    mergeFrom join (merge bottom join inputs) inputs = merge bottom join inputs := by
  have identity : join (merge bottom join inputs) bottom = merge bottom join inputs := by
    rw [laws.comm, laws.leftId]
  calc
    mergeFrom join (merge bottom join inputs) inputs =
        join (merge bottom join inputs) (mergeFrom join bottom inputs) := by
      rw [← mergeFrom_join laws, identity]
    _ = merge bottom join inputs := laws.idem _

theorem swap_next (laws : Laws bottom join) (state x y : α) (inputs : List α) :
    mergeFrom join state (x :: y :: inputs) =
    mergeFrom join state (y :: x :: inputs) := by
  simp only [mergeFrom, laws.assoc, laws.comm x y]

theorem duplicate_next (laws : Laws bottom join) (state x : α) (inputs : List α) :
    mergeFrom join state (x :: x :: inputs) = mergeFrom join state (x :: inputs) := by
  simp only [mergeFrom, laws.assoc, laws.idem]

#print axioms Bloom.bottom_le
#print axioms Bloom.join_upper_left
#print axioms Bloom.join_upper_right
#print axioms Bloom.join_least
#print axioms Bloom.join_monotone_left
#print axioms Bloom.mergeFrom_join
#print axioms Bloom.replay_idempotent
#print axioms Bloom.swap_next
#print axioms Bloom.duplicate_next

end Bloom
