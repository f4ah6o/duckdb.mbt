import Std

namespace BoolWhere

inductive Tri where | t | f | u deriving DecidableEq
inductive CmpOp where | eq | ne | lt | le | gt | ge
inductive IntAtom (ints : Nat) where | col (slot : Fin ints) | lit (v : Int32)
inductive Expr (bools ints : Nat) where
  | col (slot : Fin bools) | lit (v : Tri) | neg (x : Expr bools ints)
  | conj (x y : Expr bools ints) | disj (x y : Expr bools ints)
  | cmp (op : CmpOp) (lhs rhs : IntAtom ints)

-- The physical boundary supplies aligned, immutable columns for each slot family.
structure Batch (bools ints : Nat) where
  boolAt : Fin bools → Nat → Tri
  intAt : Fin ints → Nat → Option Int32

def readAtom (b : Batch bools ints) (r : Nat) : IntAtom ints → Option Int32
  | .col s => b.intAt s r | .lit x => some x

-- The specification compares mathematical integers, not bit patterns.
def mathCmp (a b : Int) : CmpOp → Prop
  | .eq => a = b | .ne => a ≠ b | .lt => a < b
  | .le => a ≤ b | .gt => a > b | .ge => a ≥ b
instance (a b : Int) (op : CmpOp) : Decidable (mathCmp a b op) := by
  cases op <;> unfold mathCmp <;> infer_instance

def rowSpec (b : Batch bools ints) (r : Nat) : Expr bools ints → Tri
  | .cmp op l h => match readAtom b r l, readAtom b r h with
    | some x, some y => if mathCmp x.toInt y.toInt op then .t else .f
    | _, _ => .u
  | .col s => b.boolAt s r
  | .lit v => v
  | .neg x => match rowSpec b r x with | .t => .f | .f => .t | .u => .u
  | .conj x y =>
    if rowSpec b r x = .f ∨ rowSpec b r y = .f then .f else
    if rowSpec b r x = .t ∧ rowSpec b r y = .t then .t else .u
  | .disj x y =>
    if rowSpec b r x = .t ∨ rowSpec b r y = .t then .t else
    if rowSpec b r x = .f ∧ rowSpec b r y = .f then .f else .u

-- The family parameter is the set of operands available in an AST arm.
inductive Term (α : Type) where
  | use (x : α) | const (v : Tri)
  | branch (scrut yes no unknown : Term α)
inductive ColOp where | readSlot
inductive LitOp where | literal
inductive Unary where | recurX
inductive Binary where | recurX | recurY
inductive Action where | appendRow | skip
inductive Scan where | forRange (onTrue onFalse onUnknown : Action)
-- Branch destinations of the strict signed comparison primitive.
structure CompareIR where
  rel : CmpOp → CmpOp
  onYes : Tri
  onNo : Tri
  onNull : Tri

def signedCmp (x y : Int32) : CmpOp → Bool
  | .eq => decide (x = y) | .ne => decide (x ≠ y) | .lt => decide (x < y)
  | .le => decide (x ≤ y) | .gt => decide (x > y) | .ge => decide (x ≥ y)

def CompareIR.run (k : CompareIR) (op : CmpOp) : Option Int32 → Option Int32 → Tri
  | some x, some y => if signedCmp x y (k.rel op) then k.onYes else k.onNo
  | _, _ => k.onNull

structure KernelIR where
  cmp : CompareIR
  col : Term ColOp
  lit : Term LitOp
  neg : Term Unary
  conj : Term Binary
  disj : Term Binary
  scan : Scan

def kernel : KernelIR :=
  let x : Term Binary := .use .recurX
  let y : Term Binary := .use .recurY
  { cmp := ⟨id, .t, .f, .u⟩, col := .use .readSlot, lit := .use .literal,
    neg := .branch (.use .recurX) (.const .f) (.const .t) (.const .u),
    conj := .branch x y (.const .f) (.branch y (.const .u) (.const .f) (.const .u)),
    disj := .branch x (.const .t) y (.branch y (.const .t) (.const .u) (.const .u)),
    scan := .forRange .appendRow .skip .skip }

def Term.run (env : α → Tri) : Term α → Tri
  | .use x => env x
  | .const v => v
  | .branch s a b c => match s.run env with
    | .t => a.run env | .f => b.run env | .u => c.run env

def eval (k : KernelIR) (b : Batch bools ints) (r : Nat) : Expr bools ints → Tri
  | .cmp op l h => k.cmp.run op (readAtom b r l) (readAtom b r h)
  | .col s => k.col.run fun | .readSlot => b.boolAt s r
  | .lit v => k.lit.run fun | .literal => v
  | .neg x => k.neg.run fun | .recurX => eval k b r x
  | .conj x y => k.conj.run fun | .recurX => eval k b r x | .recurY => eval k b r y
  | .disj x y => k.disj.run fun | .recurX => eval k b r x | .recurY => eval k b r y

theorem signedCmp_correct (x y : Int32) (op : CmpOp) :
    signedCmp x y op = decide (mathCmp x.toInt y.toInt op) := by
  cases op <;> simp [signedCmp, mathCmp, Int32.toInt_inj, Int32.lt_iff_toInt_lt, Int32.le_iff_toInt_le]

theorem eval_correct (b : Batch bools ints) (r : Nat) (e : Expr bools ints) : eval kernel b r e = rowSpec b r e := by
  induction e with
  | col | lit => rfl
  | cmp op l h =>
    simp only [eval, kernel, rowSpec]
    cases readAtom b r l <;> cases readAtom b r h <;> simp [CompareIR.run, signedCmp_correct]
  | neg x ih => simp only [kernel] at ih; simp only [eval, kernel, Term.run, ih, rowSpec]
  | conj x y hx hy | disj x y hx hy =>
    simp only [kernel] at hx hy
    simp only [eval, kernel, Term.run, hx, hy, rowSpec]
    cases rowSpec b r x <;> cases rowSpec b r y <;> decide

def Action.run (r : Nat) (out : List Nat) : Action → List Nat
  | .appendRow => out ++ [r] | .skip => out

def Scan.step (r : Nat) (out : List Nat) (v : Tri) : Scan → List Nat
  | .forRange a b c => (match v with | .t => a | .f => b | .u => c).run r out

def scanN (k : KernelIR) (b : Batch bools ints) (e : Expr bools ints) (r : Nat) (out : List Nat) : Nat → List Nat
  | 0 => out
  | n+1 => scanN k b e (r+1) (k.scan.step r out (eval k b r e)) n

def selectRange (b : Batch bools ints) (e : Expr bools ints) (s t : Nat) (out : List Nat) := scanN kernel b e s out (t-s)

def rows (s : Nat) : Nat → List Nat
  | 0 => [] | n+1 => s :: rows (s+1) n

private theorem scan_correct (b : Batch bools ints) (e : Expr bools ints) (s n : Nat) (out : List Nat) :
    scanN kernel b e s out n = out ++ (rows s n).filter (fun r => rowSpec b r e == .t) := by
  induction n generalizing s out with
  | zero => simp [scanN, rows]
  | succ n ih =>
    simp only [scanN, rows, ih, eval_correct]
    cases h : rowSpec b s e <;> simp [kernel, Scan.step, Action.run, h, List.append_assoc]

theorem select_range_correct (b : Batch bools ints) (e : Expr bools ints) (s t : Nat) (out : List Nat) :
    selectRange b e s t out = out ++ (rows s (t-s)).filter (fun r => rowSpec b r e == .t) :=
  scan_correct ..

private theorem scan_split (k : KernelIR) (b : Batch bools ints) (e : Expr bools ints) (s n m : Nat) (out : List Nat) :
    scanN k b e s out (n+m) = scanN k b e (s+n) (scanN k b e s out n) m := by
  induction n generalizing s out with
  | zero => simp [scanN]
  | succ n ih =>
    simpa [Nat.succ_add, scanN, Nat.add_assoc, Nat.add_comm 1] using (ih (s+1) (k.scan.step s out (eval k b s e)))

theorem select_partition_correct (b : Batch bools ints) (e : Expr bools ints) (s p t : Nat) (out : List Nat)
    (h₁ : s ≤ p) (h₂ : p ≤ t) :
    selectRange b e s t out = selectRange b e p t (selectRange b e s p out) := by
  unfold selectRange
  have h : t-s = (p-s)+(t-p) := by omega
  rw [h, scan_split, show s+(p-s) = p by omega]

end BoolWhere
