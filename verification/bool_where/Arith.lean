import BoolWhere

namespace BoolWhere

inductive ArithOp where | add | sub | mul
inductive Outcome (α : Type) where | value (v : α) | null | overflow

def mathOp (x y : Int) : ArithOp → Int
  | .add => x + y | .sub => x - y | .mul => x * y

def mathArith (op : ArithOp) : Option Int → Option Int → Outcome Int
  | some x, some y =>
    let n := mathOp x y op
    if -2^31 ≤ n ∧ n < 2^31 then .value n else .overflow
  | _, _ => .null

-- Each constructor is a primitive interpreted below and lowered by the emitter.
inductive WideExpr where | sxLeft | sxRight | bin (op : ArithOp) (l r : WideExpr)
inductive ArithIR where
  | strictCheckNarrow (expr : ArithOp → WideExpr) (lo hi : Int64)

def arithKernel : ArithIR :=
  .strictCheckNarrow (fun op => .bin op .sxLeft .sxRight) (-2147483648) 2147483647

def WideExpr.run (x y : Int32) : WideExpr → Int64
  | .sxLeft => x.toInt64 | .sxRight => y.toInt64
  | .bin op l r => match op with
    | .add => l.run x y + r.run x y
    | .sub => l.run x y - r.run x y
    | .mul => l.run x y * r.run x y

def ArithIR.run : ArithIR → ArithOp → Option Int32 → Option Int32 → Outcome Int32
  | .strictCheckNarrow expr lo hi, op, some x, some y =>
    let n := (expr op).run x y
    if lo ≤ n ∧ n ≤ hi then .value n.toInt32 else .overflow
  | _, _, _, _ => .null

private theorem abs_bound (x : Int32) : x.toInt.natAbs ≤ 2147483648 := by
  have := x.le_toInt; have := x.toInt_lt
  cases Int.natAbs_eq x.toInt <;> omega

theorem wide_bounds (op : ArithOp) (x y : Int32) :
    -2^63 ≤ mathOp x.toInt y.toInt op ∧ mathOp x.toInt y.toInt op < 2^63 := by
  have := x.le_toInt; have := x.toInt_lt; have := y.le_toInt; have := y.toInt_lt
  cases op <;> simp only [mathOp]
  · omega
  · omega
  · have h := Nat.mul_le_mul (abs_bound x) (abs_bound y)
    rw [← Int.natAbs_mul] at h
    cases Int.natAbs_eq (x.toInt * y.toInt) <;> omega

theorem wide_exact (op : ArithOp) (x y : Int32) :
    (WideExpr.bin op .sxLeft .sxRight |>.run x y).toInt = mathOp x.toInt y.toInt op := by
  have ⟨hl, hu⟩ := wide_bounds op x y
  have h : (mathOp x.toInt y.toInt op).bmod (2^64) = _ := Int.bmod_eq_self_of_le hl hu
  cases op <;> simpa [WideExpr.run, mathOp] using h

def observe : Outcome Int32 → Outcome Int
  | .value x => .value x.toInt | .null => .null | .overflow => .overflow

theorem arith_correct (op : ArithOp) (a b : Option Int32) :
    observe (arithKernel.run op a b) = mathArith op (a.map Int32.toInt) (b.map Int32.toInt) := by
  cases a with
  | none => rfl
  | some x => cases b with
    | none => rfl
    | some y =>
      simp only [arithKernel, ArithIR.run, Option.map_some, mathArith, Int64.le_iff_toInt_le, wide_exact]
      rw [show ((-2147483648 : Int64).toInt) = (-2147483648 : Int) by decide,
          show ((2147483647 : Int64).toInt) = (2147483647 : Int) by decide]
      dsimp only [Option.map]
      split
      · rename_i h
        rw [if_pos (by omega)]
        simp only [observe, Int64.toInt_toInt32, wide_exact, Outcome.value.injEq]
        exact Int.bmod_eq_self_of_le h.1 (by omega)
      · rw [if_neg (by omega)]; rfl

inductive CmpArg where | arith | literal

def cmpArgs : Bool → CmpArg × CmpArg
  | true => (.literal, .arith) | false => (.arith, .literal)

def cmpValue (op : CmpOp) (literalLeft : Bool) (v : Option Int32) (lit : Int32) :=
  let arg : CmpArg → Option Int32 := fun | .arith => v | .literal => some lit
  let (a, b) := cmpArgs literalLeft
  kernel.cmp.run op (arg a) (arg b)

-- None denotes an error, distinct from a successful unknown predicate.
def cmpResult (op : CmpOp) (literalLeft : Bool) (lit : Int32) : Outcome Int32 → Option Tri
  | .overflow => none | .null => some (cmpValue op literalLeft none lit)
  | .value v => some (cmpValue op literalLeft (some v) lit)

def cmpSpec (op : CmpOp) (literalLeft : Bool) (lit : Int) : Outcome Int → Option Tri
  | .overflow => none | .null => some .u
  | .value v => some (if literalLeft then
      (if mathCmp lit v op then .t else .f) else (if mathCmp v lit op then .t else .f))

theorem arith_cmp_correct (op : ArithOp) (c : CmpOp) (a b : Option Int32) (lit : Int32) (literalLeft : Bool) :
    cmpResult c literalLeft lit (arithKernel.run op a b) = cmpSpec c literalLeft lit.toInt
      (mathArith op (a.map Int32.toInt) (b.map Int32.toInt)) := by
  rw [← arith_correct]
  cases arithKernel.run op a b <;> cases literalLeft <;>
    simp [cmpResult, cmpValue, cmpArgs, cmpSpec, observe, kernel, CompareIR.run, signedCmp_correct]

end BoolWhere
