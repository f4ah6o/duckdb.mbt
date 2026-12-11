import Std

namespace BoolWhere

inductive Tri where | t | f | u deriving DecidableEq
inductive Expr (slots : Nat) where
  | col (slot : Fin slots) | lit (v : Tri) | neg (x : Expr slots)
  | conj (x y : Expr slots) | disj (x y : Expr slots)

-- The physical boundary must supply valid rows and an aligned, immutable column view.
abbrev Batch (slots : Nat) := Fin slots → Nat → Tri

-- Independent row semantics: SQL false dominates AND; true dominates OR.
def rowSpec (b : Batch slots) (r : Nat) : Expr slots → Tri
  | .col s => b s r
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
structure KernelIR where
  col : Term ColOp
  lit : Term LitOp
  neg : Term Unary
  conj : Term Binary
  disj : Term Binary
  scan : Scan

def kernel : KernelIR :=
  let x : Term Binary := .use .recurX
  let y : Term Binary := .use .recurY
  { col := .use .readSlot, lit := .use .literal,
    neg := .branch (.use .recurX) (.const .f) (.const .t) (.const .u),
    conj := .branch x y (.const .f) (.branch y (.const .u) (.const .f) (.const .u)),
    disj := .branch x (.const .t) y (.branch y (.const .t) (.const .u) (.const .u)),
    scan := .forRange .appendRow .skip .skip }

def Term.run (env : α → Tri) : Term α → Tri
  | .use x => env x
  | .const v => v
  | .branch s a b c => match s.run env with
    | .t => a.run env | .f => b.run env | .u => c.run env

def eval (k : KernelIR) (b : Batch slots) (r : Nat) : Expr slots → Tri
  | .col s => k.col.run fun | .readSlot => b s r
  | .lit v => k.lit.run fun | .literal => v
  | .neg x => k.neg.run fun | .recurX => eval k b r x
  | .conj x y => k.conj.run fun | .recurX => eval k b r x | .recurY => eval k b r y
  | .disj x y => k.disj.run fun | .recurX => eval k b r x | .recurY => eval k b r y

theorem eval_correct (b : Batch slots) (r : Nat) (e : Expr slots) : eval kernel b r e = rowSpec b r e := by
  induction e with
  | col | lit => rfl
  | neg x ih => simp only [kernel] at ih; simp only [eval, kernel, Term.run, ih, rowSpec]
  | conj x y hx hy | disj x y hx hy =>
    simp only [kernel] at hx hy
    simp only [eval, kernel, Term.run, hx, hy, rowSpec]
    cases rowSpec b r x <;> cases rowSpec b r y <;> decide

def Action.run (r : Nat) (out : List Nat) : Action → List Nat
  | .appendRow => out ++ [r] | .skip => out

def Scan.step (r : Nat) (out : List Nat) (v : Tri) : Scan → List Nat
  | .forRange a b c => (match v with | .t => a | .f => b | .u => c).run r out

def scanN (k : KernelIR) (b : Batch slots) (e : Expr slots) (r : Nat) (out : List Nat) : Nat → List Nat
  | 0 => out
  | n+1 => scanN k b e (r+1) (k.scan.step r out (eval k b r e)) n

def selectRange (b : Batch slots) (e : Expr slots) (s t : Nat) (out : List Nat) := scanN kernel b e s out (t-s)

def rows (s : Nat) : Nat → List Nat
  | 0 => [] | n+1 => s :: rows (s+1) n

private theorem scan_correct (b : Batch slots) (e : Expr slots) (s n : Nat) (out : List Nat) :
    scanN kernel b e s out n = out ++ (rows s n).filter (fun r => rowSpec b r e == .t) := by
  induction n generalizing s out with
  | zero => simp [scanN, rows]
  | succ n ih =>
    simp only [scanN, rows, ih, eval_correct]
    cases h : rowSpec b s e <;> simp [kernel, Scan.step, Action.run, h, List.append_assoc]

theorem select_range_correct (b : Batch slots) (e : Expr slots) (s t : Nat) (out : List Nat) :
    selectRange b e s t out = out ++ (rows s (t-s)).filter (fun r => rowSpec b r e == .t) :=
  scan_correct ..

private theorem scan_split (k : KernelIR) (b : Batch slots) (e : Expr slots) (s n m : Nat) (out : List Nat) :
    scanN k b e s out (n+m) = scanN k b e (s+n) (scanN k b e s out n) m := by
  induction n generalizing s out with
  | zero => simp [scanN]
  | succ n ih =>
    simpa [Nat.succ_add, scanN, Nat.add_assoc, Nat.add_comm 1] using (ih (s+1) (k.scan.step s out (eval k b s e)))

theorem select_partition_correct (b : Batch slots) (e : Expr slots) (s p t : Nat) (out : List Nat)
    (h₁ : s ≤ p) (h₂ : p ≤ t) :
    selectRange b e s t out = selectRange b e p t (selectRange b e s p out) := by
  unfold selectRange
  have h : t-s = (p-s)+(t-p) := by omega
  rw [h, scan_split, show s+(p-s) = p by omega]

end BoolWhere
