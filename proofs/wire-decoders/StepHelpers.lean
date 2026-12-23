import WireDecoders.Helpers

namespace WireDecoders

open Compiler.ZigAir
open Compiler.ZigAir.Memory
open Compiler.ZigAir.MemoryCallMachine
open Std.WP

theorem uint_scalar_valid {w n : Nat} (h : n < 2 ^ w) :
    (Scalar.Value.int false w n).valid = true := by
  simp [Scalar.Value.valid, Scalar.Ty.contains, Scalar.Ty.lower, Scalar.Ty.upper]
  exact_mod_cast h

theorem uint_valid {w n : Nat} (h : n < 2 ^ w) :
    (Value.scalar (.int false w n)).valid = true :=
  uint_scalar_valid h

theorem uint_hasType {w n : Nat} (h : n < 2 ^ w) :
    (Value.scalar (.int false w n)).hasType (.scalar (.int false w)) = true := by
  simp only [Value.hasType, Value.type, Scalar.Value.type, Bool.and_eq_true, decide_eq_true_eq]
  exact ⟨trivial, uint_valid h⟩

theorem bool_hasType (b : Bool) :
    (Value.scalar (.bool b)).hasType (.scalar .bool) = true := by
  cases b <;> decide

theorem nat_and_lt {a b w : Nat} (h : b < 2 ^ w) : (a &&& b) < 2 ^ w := by
  have h1 : (a &&& b) ≤ b := Nat.and_le_right
  omega

theorem okU64_valid {n : Nat} (h : n < 2 ^ 64) :
    (Value.errorScalar (.int false 64) protoErrors (.inr (.int false 64 n))).valid = true := by
  simp only [Value.valid, Scalar.Value.hasType, Scalar.Value.type, Bool.and_eq_true, decide_eq_true_eq]
  exact ⟨trivial, uint_scalar_valid h⟩

theorem okU64_hasType_nat {n : Nat} (h : n < 2 ^ 64) :
    (Value.errorScalar (.int false 64) protoErrors (.inr (.int false 64 n))).hasType
      (.errorScalar (.int false 64) protoErrors) = true := by
  simp only [Value.hasType, Value.type, Bool.and_eq_true, decide_eq_true_eq]
  exact ⟨trivial, okU64_valid h⟩

theorem finish_return_loop {ctx : VC.Context} {id : Nat} {v : Value} {after : State}
    {post : VC.Post} {errors : Exceptions}
    (hpost : post (.returned v) after) :
    wp (VC.onLoop ctx id (.returned v)) post errors after := by
  simp only [VC.onLoop, wp, WP.wpTrans]
  exact hpost

theorem finish_returned_scope {program : Program} {retTy : Ty} {frameBase : Nat} {args : List Value}
    {v : Value} {after : State} {post : Postcondition} {errors : Exceptions}
    (hty : v.hasType retTy = true)
    (hpost : post v (Memory.cleanup frameBase after)) :
    wp ({ program := program,
          start := fun s => returned (({ returnType := retTy, mark := frameBase, arguments := args } : Scope).config
            (.ret (.constant (.scalar .unit))) (fun _ => none) [] s) v s } : Task)
      post errors after := by
  simp [wp, WP.wpTrans, returned, Scope.config, ResourcePolicy.cleanup, hty, Ensures, Observes]
  exact hpost

theorem finish_repeat_loop {ctx : VC.Context} {id : Nat} {env : MemoryAir.Env} {after : State}
    {post : VC.Post} {errors : Exceptions}
    (hinv : ctx.invariants id env after) :
    wp (VC.onLoop ctx id (.repeated id env)) post errors after := by
  simp only [VC.onLoop, ↓reduceIte, wp, WP.wpTrans]
  exact hinv

theorem finish_jump_block {ctx : VC.Context} {id : Nat} {ty : Ty} {next : MemoryCallMachine.Code}
    {v : Value} {env : MemoryAir.Env} {after : State}
    {post : VC.Post} {errors : Exceptions}
    (hty : v.hasType ty = true)
    (hnext : wp (VC.Action.code ctx next (env.set id v)) post errors after) :
    wp (VC.onBlock ctx id ty next (.jumped id v env)) post errors after := by
  simp only [VC.onBlock, ↓reduceIte, hty]
  exact hnext

theorem finish_return_block {ctx : VC.Context} {id : Nat} {ty : Ty} {next : MemoryCallMachine.Code}
    {v : Value} {after : State} {post : VC.Post} {errors : Exceptions}
    (hpost : post (.returned v) after) :
    wp (VC.onBlock ctx id ty next (.returned v)) post errors after := by
  simp only [VC.onBlock, wp, WP.wpTrans]
  exact hpost

theorem ref_eval_local {env : MemoryAir.Env} {i : Nat} {v : Value}
    (hget : env i = some v) (hval : v.valid = true) :
    (MemoryAir.Ref.local i).eval env = .ok v := by
  simp [MemoryAir.Ref.eval, hget, hval, bind, Except.bind]

theorem eval_load {args : List Value} {env : MemoryAir.Env} {s : State} {i : Nat} {ptr v : Value}
    (hget : env i = some ptr) (hptr : ptr.valid = true) (hload : load s ptr = .ok v) :
    (MemoryAir.Prim.load (.local i)).eval args env s = (.ok v, s) := by
  simp [MemoryAir.Prim.eval, MemoryAir.Prim.transition, MemoryAir.Ref.eval,
    hget, hptr, hload, bind, Except.bind]

theorem eval_store {args : List Value} {env : MemoryAir.Env} {s s' : State} {ip iv : Nat} {ptr v : Value}
    (hgp : env ip = some ptr) (hptr : ptr.valid = true)
    (hgv : env iv = some v) (hv : v.valid = true)
    (hstore : store s ptr v = .ok s') :
    (MemoryAir.Prim.store (.local ip) (.local iv)).eval args env s = (.ok (.scalar .unit), s') := by
  simp [MemoryAir.Prim.eval, MemoryAir.Prim.transition, MemoryAir.Ref.eval,
    hgp, hptr, hgv, hv, hstore, bind, Except.bind]

theorem eval_testError_ok {args : List Value} {env : MemoryAir.Env} {s : State}
    {i : Nat} {nonError : Bool} {sty : Scalar.Ty} {errs : List String} {sv : Scalar.Value}
    (hget : env i = some (.errorScalar sty errs (.inr sv)))
    (hty : sv.type = sty) (hv : sv.valid = true) :
    (MemoryAir.Prim.testError nonError (.local i)).eval args env s = (.ok (.scalar (.bool nonError)), s) := by
  simp [MemoryAir.Prim.eval, MemoryAir.Prim.transition, MemoryAir.Ref.eval, hget,
    Value.valid, Scalar.Value.hasType, hty, hv, Memory.testError, bind, Except.bind]

theorem eval_unwrapError_ok {args : List Value} {env : MemoryAir.Env} {s : State}
    {i : Nat} {sty : Scalar.Ty} {errs : List String} {sv : Scalar.Value}
    (hget : env i = some (.errorScalar sty errs (.inr sv)))
    (hty : sv.type = sty) (hv : sv.valid = true) :
    (MemoryAir.Prim.unwrapError true (.local i)).eval args env s = (.ok (.scalar sv), s) := by
  simp [MemoryAir.Prim.eval, MemoryAir.Prim.transition, MemoryAir.Ref.eval, hget,
    Value.valid, Scalar.Value.hasType, hty, hv, Memory.unwrapError, bind, Except.bind]

theorem eval_wrapScalarError_ok {args : List Value} {env : MemoryAir.Env} {s : State}
    {i : Nat} {sty : Scalar.Ty} {errs : List String} {sv : Scalar.Value}
    (hget : env i = some (.scalar sv)) (hty : sv.type = sty) (hv : sv.valid = true) :
    (MemoryAir.Prim.wrapScalarError sty errs (.local i)).eval args env s =
      (.ok (.errorScalar sty errs (.inr sv)), s) := by
  simp [MemoryAir.Prim.eval, MemoryAir.Prim.transition, MemoryAir.Ref.eval, hget, Value.valid, hv,
    Memory.wrapScalarError, Scalar.Value.hasType, hty, bind, Except.bind]

theorem eval_scalar_cmp_eq_const {args : List Value} {env : MemoryAir.Env} {s : State}
    {i w x c : Nat}
    (hget : env i = some (.scalar (.int false w x))) (hx : x < 2 ^ w) (hc : c < 2 ^ w) :
    (MemoryAir.Prim.scalar (.comparison .eq (.local i) (.constant (.int false w c)))).eval args env s =
      (.ok (.scalar (.bool (decide (x = c)))), s) := by
  have hvx : (Scalar.Value.int false w x).valid = true := uint_scalar_valid hx
  have hvc : (Scalar.Value.int false w c).valid = true := uint_scalar_valid hc
  simp [MemoryAir.Prim.eval, MemoryAir.Prim.transition, MemoryAir.scalarEnv,
    Scalar.Prim.eval, Scalar.Ref.eval, Scalar.Comparison.eval, hget, hvx, hvc, bind, Except.bind]
  omega

theorem eval_scalar_cmp_gt_const {args : List Value} {env : MemoryAir.Env} {s : State}
    {i w x c : Nat}
    (hget : env i = some (.scalar (.int false w x))) (hx : x < 2 ^ w) (hc : c < 2 ^ w) :
    (MemoryAir.Prim.scalar (.comparison .gt (.local i) (.constant (.int false w c)))).eval args env s =
      (.ok (.scalar (.bool (decide (x > c)))), s) := by
  have hvx : (Scalar.Value.int false w x).valid = true := uint_scalar_valid hx
  have hvc : (Scalar.Value.int false w c).valid = true := uint_scalar_valid hc
  simp [MemoryAir.Prim.eval, MemoryAir.Prim.transition, MemoryAir.scalarEnv,
    Scalar.Prim.eval, Scalar.Ref.eval, Scalar.Comparison.eval, hget, hvx, hvc, bind, Except.bind]

theorem eval_scalar_bitAnd_const {args : List Value} {env : MemoryAir.Env} {s : State}
    {i w x c : Nat}
    (hget : env i = some (.scalar (.int false w x))) (hx : x < 2 ^ w) (hc : c < 2 ^ w) :
    (MemoryAir.Prim.scalar (.bitAnd (.local i) (.constant (.int false w c)))).eval args env s =
      (.ok (.scalar (.int false w (x &&& c))), s) := by
  have hvx : (Scalar.Value.int false w x).valid = true := uint_scalar_valid hx
  have hvc : (Scalar.Value.int false w c).valid = true := uint_scalar_valid hc
  simp [MemoryAir.Prim.eval, MemoryAir.Prim.transition, MemoryAir.scalarEnv,
    Scalar.Prim.eval, Scalar.Ref.eval, hget, hvx, hvc, bind, Except.bind]

theorem eval_scalar_bitOr {args : List Value} {env : MemoryAir.Env} {s : State}
    {il ir w x y : Nat}
    (hgl : env il = some (.scalar (.int false w x))) (hx : x < 2 ^ w)
    (hgr : env ir = some (.scalar (.int false w y))) (hy : y < 2 ^ w) :
    (MemoryAir.Prim.scalar (.bitOr (.local il) (.local ir))).eval args env s =
      (.ok (.scalar (.int false w (x ||| y))), s) := by
  have hvx : (Scalar.Value.int false w x).valid = true := uint_scalar_valid hx
  have hvy : (Scalar.Value.int false w y).valid = true := uint_scalar_valid hy
  simp [MemoryAir.Prim.eval, MemoryAir.Prim.transition, MemoryAir.scalarEnv,
    Scalar.Prim.eval, Scalar.Ref.eval, hgl, hgr, hvx, hvy, bind, Except.bind]

theorem eval_scalar_cast_unchecked {args : List Value} {env : MemoryAir.Env} {s : State}
    {i w1 w2 x : Nat}
    (hget : env i = some (.scalar (.int false w1 x))) (hx1 : x < 2 ^ w1) (hx2 : x < 2 ^ w2) :
    (MemoryAir.Prim.scalar (.cast .unchecked (.int false w2) (.local i))).eval args env s =
      (.ok (.scalar (.int false w2 x)), s) := by
  have hvx : (Scalar.Value.int false w1 x).valid = true := uint_scalar_valid hx1
  have hin : (Scalar.Ty.int false w2).contains x = true := uint_scalar_valid hx2
  simp [MemoryAir.Prim.eval, MemoryAir.Prim.transition, MemoryAir.scalarEnv,
    Scalar.Prim.eval, Scalar.Ref.eval, Scalar.integer, hget, hvx, hin, bind, Except.bind]

theorem eval_scalar_shiftLeft_u64_const {args : List Value} {env : MemoryAir.Env} {s : State}
    {i x c : Nat}
    (hget : env i = some (.scalar (.int false 64 x))) (hx : x < 2 ^ 64) (hc : c < 64) :
    (MemoryAir.Prim.scalar (.shiftLeft (.local i) (.constant (.int false 6 c)))).eval args env s =
      (.ok (.scalar (.int false 64 ((x <<< c) % 2 ^ 64))), s) := by
  have hvx : (Scalar.Value.int false 64 x).valid = true := uint_scalar_valid hx
  have hvc : (Scalar.Value.int false 6 c).valid = true := uint_scalar_valid (w := 6) (by omega)
  have hscw : Scalar.shiftCountWidth 64 = 6 := by decide
  simp [MemoryAir.Prim.eval, MemoryAir.Prim.transition, MemoryAir.scalarEnv,
    Scalar.Prim.eval, Scalar.Ref.eval, hscw, Scalar.integer, Scalar.normalize,
    hget, hvx, hvc, hc, bind, Except.bind]

theorem eval_scalar_shiftLeft_u64 {args : List Value} {env : MemoryAir.Env} {s : State}
    {il ir x c : Nat}
    (hgl : env il = some (.scalar (.int false 64 x))) (hx : x < 2 ^ 64)
    (hgr : env ir = some (.scalar (.int false 6 c))) (hc : c < 64) :
    (MemoryAir.Prim.scalar (.shiftLeft (.local il) (.local ir))).eval args env s =
      (.ok (.scalar (.int false 64 ((x <<< c) % 2 ^ 64))), s) := by
  have hvx : (Scalar.Value.int false 64 x).valid = true := uint_scalar_valid hx
  have hvc : (Scalar.Value.int false 6 c).valid = true := uint_scalar_valid (w := 6) (by omega)
  have hscw : Scalar.shiftCountWidth 64 = 6 := by decide
  simp [MemoryAir.Prim.eval, MemoryAir.Prim.transition, MemoryAir.scalarEnv,
    Scalar.Prim.eval, Scalar.Ref.eval, hscw, Scalar.integer, Scalar.normalize,
    hgl, hgr, hvx, hvc, hc, bind, Except.bind]

theorem eval_scalar_add_unchecked_const {args : List Value} {env : MemoryAir.Env} {s : State}
    {i w x c : Nat}
    (hget : env i = some (.scalar (.int false w x))) (hx : x < 2 ^ w) (hc : c < 2 ^ w)
    (hsum : x + c < 2 ^ w) :
    (MemoryAir.Prim.scalar (.arithmetic .add .unchecked (.local i) (.constant (.int false w c)))).eval args env s =
      (.ok (.scalar (.int false w (x + c))), s) := by
  have hvx : (Scalar.Value.int false w x).valid = true := uint_scalar_valid hx
  have hvc : (Scalar.Value.int false w c).valid = true := uint_scalar_valid hc
  have hin : (Scalar.Ty.int false w).contains (x + c : Nat) = true := uint_scalar_valid hsum
  simp [MemoryAir.Prim.eval, MemoryAir.Prim.transition, MemoryAir.scalarEnv,
    Scalar.Prim.eval, Scalar.Ref.eval, Scalar.Arithmetic.eval, Scalar.integer,
    hget, hvx, hvc, bind, Except.bind]
  have hcast : ((x : Int) + (c : Int)) = ((x + c : Nat) : Int) := by omega
  rw [hcast, hin]
  rfl

end WireDecoders
