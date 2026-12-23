import WireDecoders.Uvarint

namespace WireDecoders

open Compiler.ZigAir
open Compiler.ZigAir.Memory
open Compiler.ZigAir.MemoryCallMachine
open MemoryAir.Verify
open Std.WP Lean.Order
set_option maxRecDepth 32768
set_option maxHeartbeats 8000000

def okI32 (v : Int) : Value :=
  .errorScalar (.int true 32) protoErrors (.inr (.int true 32 v))

def errI32Truncated : Value :=
  .errorScalar (.int true 32) protoErrors (.inl "Truncated")

def errI32Overflow : Value :=
  .errorScalar (.int true 32) protoErrors (.inl "Overflow")

def okI64 (v : Int) : Value :=
  .errorScalar (.int true 64) protoErrors (.inr (.int true 64 v))

def errI64Truncated : Value :=
  .errorScalar (.int true 64) protoErrors (.inl "Truncated")

def errI64Overflow : Value :=
  .errorScalar (.int true 64) protoErrors (.inl "Overflow")

/-- ZigZag decoding on a `w`-bit unsigned value:
    even `2k ↦ k`, odd `2k + 1 ↦ -(k + 1)`. -/
def zigzagSigned (w : Nat) (v : Nat) : Int :=
  let u := v % 2 ^ w
  if u % 2 = 0 then ((u / 2 : Nat) : Int)
  else -(((u / 2 : Nat) : Int) + 1)

theorem zigzagSigned_in_range {w v : Nat} (hw : 1 ≤ w) :
    -(2 ^ (w - 1) : Int) ≤ zigzagSigned w v ∧ zigzagSigned w v < 2 ^ (w - 1) := by
  unfold zigzagSigned
  dsimp only
  have hu : v % 2 ^ w < 2 ^ w := Nat.mod_lt _ (Nat.two_pow_pos w)
  have h2w : 2 ^ w = 2 * 2 ^ (w - 1) := by
    obtain ⟨m, rfl⟩ : ∃ m, w = m + 1 := ⟨w - 1, by omega⟩
    simp [Nat.pow_succ, Nat.mul_comm]
  have hdiv : v % 2 ^ w / 2 < 2 ^ (w - 1) := by omega
  have hdivI : ((v % 2 ^ w / 2 : Nat) : Int) < (2 ^ (w - 1) : Int) := by exact_mod_cast hdiv
  split <;> omega

private theorem uvarintFrom_val_lt (bytes : Nat → BitVec 8) (len pos acc k val endPos : Nat)
    (hacc : acc < 2 ^ 64) (h : uvarintFrom bytes len pos acc k = .ok val endPos) :
    val < 2 ^ 64 := by
  unfold uvarintFrom at h
  dsimp only at h
  split at h
  · split at h
    · split at h
      · cases h
      · cases h
        exact Nat.or_lt_two_pow hacc (Nat.mod_lt _ (by decide))
    · split at h
      · cases h
        exact Nat.or_lt_two_pow hacc (Nat.mod_lt _ (by decide))
      · split at h
        · exact uvarintFrom_val_lt bytes len (pos + 1) _ (k + 1) val endPos
            (Nat.or_lt_two_pow hacc (Nat.mod_lt _ (by decide))) h
        · cases h
  · cases h
termination_by 10 - k

theorem uvarintSpec_val_lt {bytes : Nat → BitVec 8} {len pos val endPos : Nat}
    (h : uvarintSpec bytes len pos = .ok val endPos) : val < 2 ^ 64 :=
  uvarintFrom_val_lt bytes len pos 0 0 val endPos (by decide) h

theorem zigzag_normalize {w u : Nat} (hw : 1 ≤ w) (hu : u < 2 ^ w) :
    Scalar.normalize true w
      ((Nat.xor (u >>> 1) (Scalar.normalize false w (0 - ((u &&& 1 : Nat) : Int))).toNat : Nat) : Int) =
    zigzagSigned w u := by
  obtain ⟨m, rfl⟩ : ∃ m, w = m + 1 := ⟨w - 1, by omega⟩
  have h2w : 2 ^ (m + 1) = 2 * 2 ^ m := by simp [Nat.pow_succ, Nat.mul_comm]
  have hhalf : u >>> 1 = u / 2 := Nat.shiftRight_eq_div_pow u 1
  have hlsb : u &&& 1 = u % 2 := Nat.and_one_is_mod u
  have hhalf_lt : u / 2 < 2 ^ m := by omega
  have hpos : (0 : Int) < 2 ^ (m + 1) := by exact_mod_cast Nat.two_pow_pos (m + 1)
  dsimp only [zigzagSigned, Scalar.normalize]
  rw [Nat.mod_eq_of_lt hu, hhalf, hlsb]
  simp only [Nat.add_sub_cancel, Bool.false_and, Bool.false_eq_true, ↓reduceIte, Bool.true_and]
  by_cases he : u % 2 = 0
  · have hmod0 : ((0 - (0 : Int)) % (2 ^ (m + 1) : Int)) = 0 := by simp
    have hmod_half : ((u / 2 : Nat) : Int) % (2 ^ (m + 1) : Int) = (u / 2 : Nat) := by
      rw [Int.emod_eq_of_lt (by omega) (by exact_mod_cast (show u / 2 < 2 ^ (m + 1) by omega))]
    have hge : ¬((u / 2 : Nat) : Int) ≥ (2 ^ m : Int) := by
      have : ((u / 2 : Nat) : Int) < (2 ^ m : Int) := by exact_mod_cast hhalf_lt
      omega
    have hxor0 : Nat.xor (u / 2) 0 = u / 2 := Nat.xor_zero _
    simp only [he, ↓reduceIte, Int.ofNat_zero, hmod0, Int.toNat_zero, hxor0, hmod_half]
    simp; omega
  · have h1 : u % 2 = 1 := by omega
    have hmod1 : ((0 - (1 : Int)) % (2 ^ (m + 1) : Int)) = (2 ^ (m + 1) : Int) - 1 := by
      rw [show (0 - (1 : Int)) = ((2 ^ (m + 1) : Int) - 1) + (-1) * (2 ^ (m + 1) : Int) by omega,
        Int.add_mul_emod_self_right, Int.emod_eq_of_lt (by omega) (by omega)]
    have htoNat : ((2 ^ (m + 1) : Int) - 1).toNat = 2 ^ (m + 1) - 1 := by
      have hcast : ((2 ^ (m + 1) - 1 : Nat) : Int) = (2 ^ (m + 1) : Int) - 1 := by
        have h1le : 1 ≤ 2 ^ (m + 1) := Nat.two_pow_pos (m + 1)
        rw [Int.ofNat_sub h1le]; rfl
      rw [← hcast, Int.toNat_natCast]
    have hxor : Nat.xor (u / 2) (2 ^ (m + 1) - 1) = (2 ^ (m + 1) - 1) - (u / 2) := by
      have hbv := congrArg BitVec.toNat (BitVec.xor_allOnes (x := BitVec.ofNat (m + 1) (u / 2)))
      simp only [BitVec.toNat_xor, BitVec.toNat_ofNat, BitVec.toNat_allOnes, BitVec.toNat_not,
        Nat.mod_eq_of_lt (show u / 2 < 2 ^ (m + 1) by omega)] at hbv
      exact hbv
    have hlt : (2 ^ (m + 1) - 1) - u / 2 < 2 ^ (m + 1) := by omega
    have hmodx : (((2 ^ (m + 1) - 1) - u / 2 : Nat) : Int) % (2 ^ (m + 1) : Int) =
        (((2 ^ (m + 1) - 1) - u / 2 : Nat) : Int) :=
      Int.emod_eq_of_lt (by omega) (by exact_mod_cast hlt)
    have hge : (((2 ^ (m + 1) - 1) - u / 2 : Nat) : Int) ≥ (2 ^ m : Int) := by
      have : 2 ^ m ≤ (2 ^ (m + 1) - 1) - u / 2 := by omega
      exact_mod_cast this
    simp only [h1, ↓reduceIte, Int.ofNat_one, hmod1, htoNat, hxor, hmodx,
      decide_eq_true (show m + 1 > 0 ∧ (((2 ^ (m + 1) - 1) - u / 2 : Nat) : Int) ≥ (2 ^ m : Int) from ⟨by omega, hge⟩)]
    have hsub : (((2 ^ (m + 1) - 1) - u / 2 : Nat) : Int) = (2 ^ (m + 1) : Int) - 1 - ((u / 2 : Nat) : Int) := by
      have hle : u / 2 ≤ 2 ^ (m + 1) - 1 := by omega
      have h1le : 1 ≤ 2 ^ (m + 1) := Nat.two_pow_pos (m + 1)
      rw [Int.ofNat_sub hle, Int.ofNat_sub h1le]; rfl
    omega

theorem zigzagSigned_mod {w v : Nat} : zigzagSigned w (v % 2 ^ w) = zigzagSigned w v := by
  simp [zigzagSigned]

def varintPost (before : State) (decId : Nat) (view : ByteArray.View) (bytes : Nat → BitVec 8)
    (pos : Nat) (result : Value) (after : State) : Prop :=
  (match uvarintSpec bytes view.length pos with
  | .ok val endPos =>
      result = okI32 (zigzagSigned 32 val) ∧ DecoderState after decId view bytes endPos
  | .truncated endPos =>
      result = errI32Truncated ∧ DecoderState after decId view bytes endPos
  | .overflow endPos =>
      result = errI32Overflow ∧ DecoderState after decId view bytes endPos) ∧
  DecoderStep decId before after

def varlongPost (before : State) (decId : Nat) (view : ByteArray.View) (bytes : Nat → BitVec 8)
    (pos : Nat) (result : Value) (after : State) : Prop :=
  (match uvarintSpec bytes view.length pos with
  | .ok val endPos =>
      result = okI64 (zigzagSigned 64 val) ∧ DecoderState after decId view bytes endPos
  | .truncated endPos =>
      result = errI64Truncated ∧ DecoderState after decId view bytes endPos
  | .overflow endPos =>
      result = errI64Overflow ∧ DecoderState after decId view bytes endPos) ∧
  DecoderStep decId before after

private theorem signed32_valid {v : Int} (hlo : -(2 ^ 31 : Int) ≤ v) (hhi : v < 2 ^ 31) :
    (Scalar.Value.int true 32 v).valid = true := by
  simp only [Scalar.Value.valid, Scalar.Ty.contains, Scalar.Ty.lower, Scalar.Ty.upper]
  exact decide_eq_true ⟨hlo, hhi⟩

private theorem signed64_valid {v : Int} (hlo : -(2 ^ 63 : Int) ≤ v) (hhi : v < 2 ^ 63) :
    (Scalar.Value.int true 64 v).valid = true := by
  simp only [Scalar.Value.valid, Scalar.Ty.contains, Scalar.Ty.lower, Scalar.Ty.upper]
  exact decide_eq_true ⟨hlo, hhi⟩

private theorem signed32_hasType {v : Int} (hlo : -(2 ^ 31 : Int) ≤ v) (hhi : v < 2 ^ 31) :
    (Value.scalar (.int true 32 v)).hasType (.scalar (.int true 32)) = true := by
  simp [Value.hasType, Value.type, Scalar.Value.type, Value.valid, signed32_valid hlo hhi]

private theorem signed64_hasType {v : Int} (hlo : -(2 ^ 63 : Int) ≤ v) (hhi : v < 2 ^ 63) :
    (Value.scalar (.int true 64 v)).hasType (.scalar (.int true 64)) = true := by
  simp [Value.hasType, Value.type, Scalar.Value.type, Value.valid, signed64_valid hlo hhi]

private theorem okI32_hasType {v : Int} (hlo : -(2 ^ 31 : Int) ≤ v) (hhi : v < 2 ^ 31) :
    (okI32 v).hasType (.errorScalar (.int true 32) protoErrors) = true := by
  simp [okI32, Value.hasType, Value.type, Value.valid, Scalar.Value.hasType, Scalar.Value.type,
    signed32_valid hlo hhi, protoErrors]

private theorem okI64_hasType {v : Int} (hlo : -(2 ^ 63 : Int) ≤ v) (hhi : v < 2 ^ 63) :
    (okI64 v).hasType (.errorScalar (.int true 64) protoErrors) = true := by
  simp [okI64, Value.hasType, Value.type, Value.valid, Scalar.Value.hasType, Scalar.Value.type,
    signed64_valid hlo hhi, protoErrors]

private theorem eval_trunc32 {args : List Value} {env : MemoryAir.Env} {s : State} {i v : Nat}
    (hget : env i = some (.scalar (.int false 64 v))) (hv : v < 2 ^ 64) :
    (MemoryAir.Prim.scalar (.cast .trunc (.int false 32) (.local i))).eval args env s =
      (.ok (.scalar (.int false 32 (v % 2 ^ 32))), s) := by
  have hv64 : (Scalar.Value.int false 64 v).valid = true := uint_scalar_valid hv
  have hmod : ((v : Int) % (2 ^ 32 : Int)) = ((v % 2 ^ 32 : Nat) : Int) := by
    exact_mod_cast (Int.natCast_emod v (2 ^ 32)).symm
  simp [MemoryAir.Prim.eval, MemoryAir.Prim.transition, MemoryAir.scalarEnv,
    Scalar.Prim.eval, Scalar.Ref.eval, Scalar.integer, Scalar.normalize,
    hget, hv64, bind, Except.bind]

private theorem eval_shiftRight1 {args : List Value} {env : MemoryAir.Env} {s : State} {i w sw u : Nat}
    (hget : env i = some (.scalar (.int false w u))) (hu : u < 2 ^ w)
    (hscw : Scalar.shiftCountWidth w = sw) (hsw : 1 < 2 ^ sw) (hw : 1 < w) :
    (MemoryAir.Prim.scalar (.shiftRight (.local i) (.constant (.int false sw 1)))).eval args env s =
      (.ok (.scalar (.int false w (u >>> 1))), s) := by
  have hvu : (Scalar.Value.int false w u).valid = true := uint_scalar_valid hu
  have hv1 : (Scalar.Value.int false sw 1).valid = true := uint_scalar_valid hsw
  have hw0 : w ≠ 0 := by omega
  simp [MemoryAir.Prim.eval, MemoryAir.Prim.transition, MemoryAir.scalarEnv,
    Scalar.Prim.eval, Scalar.Ref.eval, hscw, hw0, hw, hget, hvu, hv1, bind, Except.bind]

private theorem eval_sub_wrapping0 {args : List Value} {env : MemoryAir.Env} {s : State} {i w a : Nat}
    (hget : env i = some (.scalar (.int false w a))) (ha : a < 2 ^ w) :
    (MemoryAir.Prim.scalar (.arithmetic .sub .wrapping (.constant (.int false w 0)) (.local i))).eval args env s =
      (.ok (.scalar (.int false w (Scalar.normalize false w (0 - (a : Int))).toNat)), s) := by
  have hva : (Scalar.Value.int false w a).valid = true := uint_scalar_valid ha
  have hv0 : (Scalar.Value.int false w 0).valid = true := uint_scalar_valid (Nat.two_pow_pos w)
  have hnn : 0 ≤ Scalar.normalize false w (0 - (a : Int)) := by
    simp only [Scalar.normalize, Bool.false_and, Bool.false_eq_true, ↓reduceIte]
    have hpos : (0 : Int) < 2 ^ w := by exact_mod_cast Nat.two_pow_pos w
    exact Int.emod_nonneg _ (by omega)
  have htoNat : ((Scalar.normalize false w (0 - (a : Int))).toNat : Int) =
      Scalar.normalize false w (0 - (a : Int)) := Int.toNat_of_nonneg hnn
  simp [MemoryAir.Prim.eval, MemoryAir.Prim.transition, MemoryAir.scalarEnv,
    Scalar.Prim.eval, Scalar.Ref.eval, Scalar.Arithmetic.eval, Scalar.integer,
    hget, hva, hv0, bind, Except.bind]
  have hnn' : 0 ≤ Scalar.normalize false w (-(a : Int)) := by simpa using hnn
  omega

private theorem eval_bitXor_u {args : List Value} {env : MemoryAir.Env} {s : State} {il ir w a b : Nat}
    (hgl : env il = some (.scalar (.int false w a))) (ha : a < 2 ^ w)
    (hgr : env ir = some (.scalar (.int false w b))) (hb : b < 2 ^ w) :
    (MemoryAir.Prim.scalar (.bitXor (.local il) (.local ir))).eval args env s =
      (.ok (.scalar (.int false w (Nat.xor a b))), s) := by
  have hva : (Scalar.Value.int false w a).valid = true := uint_scalar_valid ha
  have hvb : (Scalar.Value.int false w b).valid = true := uint_scalar_valid hb
  simp [MemoryAir.Prim.eval, MemoryAir.Prim.transition, MemoryAir.scalarEnv,
    Scalar.Prim.eval, Scalar.Ref.eval, hgl, hgr, hva, hvb, bind, Except.bind]

private theorem eval_bitcast_s {args : List Value} {env : MemoryAir.Env} {s : State} {i w x : Nat}
    (hget : env i = some (.scalar (.int false w x))) (hx : x < 2 ^ w) :
    (MemoryAir.Prim.scalar (.cast .bitcast (.int true w) (.local i))).eval args env s =
      (.ok (.scalar (.int true w (Scalar.normalize true w (x : Int)))), s) := by
  have hvx : (Scalar.Value.int false w x).valid = true := uint_scalar_valid hx
  simp [MemoryAir.Prim.eval, MemoryAir.Prim.transition, MemoryAir.scalarEnv,
    Scalar.Prim.eval, Scalar.Ref.eval, Scalar.integer, hget, hvx, bind, Except.bind]

private theorem eval_testError_err {args : List Value} {env : MemoryAir.Env} {s : State}
    {i : Nat} {ty : Scalar.Ty} {allowed : List String} {name : String}
    (hget : env i = some (.errorScalar ty allowed (.inl name)))
    (hmem : name ∈ allowed) :
    (MemoryAir.Prim.testError false (.local i)).eval args env s =
      (.ok (.scalar (.bool true)), s) := by
  have hval : (Value.errorScalar ty allowed (.inl name)).valid = true := by
    simp [Value.valid, hmem]
  simp [MemoryAir.Prim.eval, MemoryAir.Prim.transition, ref_eval_local hget hval,
    Memory.testError, bind, Except.bind]

private theorem eval_unwrapError_err {args : List Value} {env : MemoryAir.Env} {s : State}
    {i : Nat} {ty : Scalar.Ty} {allowed : List String} {name : String}
    (hget : env i = some (.errorScalar ty allowed (.inl name)))
    (hmem : name ∈ allowed) :
    (MemoryAir.Prim.unwrapError false (.local i)).eval args env s =
      (.ok (.errorValue .tag allowed (some name)), s) := by
  have hval : (Value.errorScalar ty allowed (.inl name)).valid = true := by
    simp [Value.valid, hmem]
  simp [MemoryAir.Prim.eval, MemoryAir.Prim.transition, ref_eval_local hget hval,
    Memory.unwrapError, bind, Except.bind]

private theorem eval_wrapScalarError_err {args : List Value} {env : MemoryAir.Env} {s : State}
    {i : Nat} {ty : Scalar.Ty} {allowed : List String} {name : String}
    (hget : env i = some (.errorValue .tag allowed (some name)))
    (hmem : name ∈ allowed) :
    (MemoryAir.Prim.wrapScalarError ty allowed (.local i)).eval args env s =
      (.ok (.errorScalar ty allowed (.inl name)), s) := by
  have hval : (Value.errorValue .tag allowed (some name)).valid = true := by
    simp [Value.valid, hmem]
  simp [MemoryAir.Prim.eval, MemoryAir.Prim.transition, ref_eval_local hget hval,
    Memory.wrapScalarError, hmem, bind, Except.bind]

private theorem normalize_false_toNat_lt {w a : Nat} :
    (Scalar.normalize false w (0 - (a : Int))).toNat < 2 ^ w := by
  simp only [Scalar.normalize, Bool.false_and, Bool.false_eq_true, ↓reduceIte]
  have hpos : (0 : Int) < ((2 ^ w : Nat) : Int) := by exact_mod_cast Nat.two_pow_pos w
  have hlt : (0 - (a : Int)) % ((2 ^ w : Nat) : Int) < ((2 ^ w : Nat) : Int) := Int.emod_lt_of_pos _ hpos
  have hpow : ((2 ^ w : Nat) : Int) = (2 ^ w : Int) := by simp
  rw [hpow] at hlt
  omega

private theorem varint_ok_body {ctx : VC.Context} {env : MemoryAir.Env}
    {post : VC.Post} {errors : Exceptions} {after : State} {val : Nat}
    (hget5 : env 5 = some (okU64 val))
    (hval_lt : val < 2 ^ 64)
    (hret : post (.returned (okI32 (zigzagSigned 32 val))) after) :
    wp (VC.Action.code ctx
      (.bind 45 (.scalar .bool) (.memory (.testError false (.local 5))) <|
        .branch (.local 45)
          (.bind 6 (.errorValue .tag protoErrors) (.memory (.unwrapError false (.local 5))) <|
            .bind 7 (.errorScalar (.int true 32) protoErrors) (.memory (.wrapScalarError (.int true 32) protoErrors (.local 6))) <|
            .ret (.local 7))
          (.bind 9 (.scalar (.int false 64)) (.memory (.unwrapError true (.local 5))) <|
            .bind 10 (.scalar (.int false 32)) (.memory (.scalar (.cast .trunc (.int false 32) (.local 9)))) <|
            .bind 11 (.scalar (.int false 32)) (.memory (.scalar (.shiftRight (.local 10) (.constant (.int false 5 1))))) <|
            .bind 12 (.scalar (.int false 32)) (.memory (.scalar (.bitAnd (.local 10) (.constant (.int false 32 1))))) <|
            .bind 13 (.scalar (.int false 32)) (.memory (.scalar (.arithmetic .sub .wrapping (.constant (.int false 32 0)) (.local 12)))) <|
            .bind 14 (.scalar (.int false 32)) (.memory (.scalar (.bitXor (.local 11) (.local 13)))) <|
            .bind 15 (.scalar (.int true 32)) (.memory (.scalar (.cast .bitcast (.int true 32) (.local 14)))) <|
            .bind 16 (.errorScalar (.int true 32) protoErrors) (.memory (.wrapScalarError (.int true 32) protoErrors (.local 15))) <|
            .ret (.local 16))) env)
      post errors after := by
  apply step_bind_memory (v := .scalar (.bool false)) (s' := after)
  · exact eval_testError_ok (sty := .int false 64) (errs := protoErrors) (sv := .int false 64 val) hget5 rfl (uint_scalar_valid hval_lt)
  · decide
  apply step_branch_false
  · exact ref_eval_local (by simp [Control.Env.set]) (by decide)
  apply step_bind_memory (v := .scalar (.int false 64 val)) (s' := after)
  · exact eval_unwrapError_ok (sty := .int false 64) (errs := protoErrors) (sv := .int false 64 val) (by simp [Control.Env.set, hget5]) rfl (uint_scalar_valid hval_lt)
  · exact uint_hasType hval_lt
  generalize hu_eq : val % 2 ^ 32 = u
  have hu_lt : u < 2 ^ 32 := hu_eq ▸ Nat.mod_lt _ (Nat.two_pow_pos 32)
  generalize hp10 : (MemoryAir.Prim.scalar (.cast .trunc (.int false 32) (.local 9))) = p10
  apply step_bind_memory (v := .scalar (.int false 32 u)) (s' := after)
  · subst hp10; rw [← hu_eq]; exact eval_trunc32 (by simp [Control.Env.set]) hval_lt
  · exact uint_hasType hu_lt
  generalize hhalf_eq : u >>> 1 = half
  have hhalf_lt : half < 2 ^ 32 := by rw [← hhalf_eq, Nat.shiftRight_eq_div_pow]; omega
  generalize hp11 : (MemoryAir.Prim.scalar (.shiftRight (.local 10) (.constant (.int false 5 1)))) = p11
  apply step_bind_memory (v := .scalar (.int false 32 half)) (s' := after)
  · subst hp11; rw [← hhalf_eq]; exact eval_shiftRight1 (by simp [Control.Env.set]) hu_lt (by decide) (by decide) (by decide)
  · exact uint_hasType hhalf_lt
  generalize hlsb_eq : u &&& 1 = lsb
  have hlsb_lt : lsb < 2 ^ 32 := hlsb_eq ▸ nat_and_lt (by omega)
  generalize hp12 : (MemoryAir.Prim.scalar (.bitAnd (.local 10) (.constant (.int false 32 1)))) = p12
  apply step_bind_memory (v := .scalar (.int false 32 lsb)) (s' := after)
  · subst hp12; rw [← hlsb_eq]; exact eval_scalar_bitAnd_const (by simp [Control.Env.set]) hu_lt (by decide)
  · exact uint_hasType hlsb_lt
  generalize hmask_eq : (Scalar.normalize false 32 (0 - (lsb : Int))).toNat = mask
  have hmask_lt : mask < 2 ^ 32 := hmask_eq ▸ normalize_false_toNat_lt
  generalize hp13 : (MemoryAir.Prim.scalar (.arithmetic .sub .wrapping (.constant (.int false 32 0)) (.local 12))) = p13
  apply step_bind_memory (v := .scalar (.int false 32 mask)) (s' := after)
  · subst hp13; rw [← hmask_eq]; exact eval_sub_wrapping0 (by simp [Control.Env.set]) hlsb_lt
  · exact uint_hasType hmask_lt
  generalize hxor_eq : Nat.xor half mask = xval
  have hxor_lt : xval < 2 ^ 32 := hxor_eq ▸ Nat.xor_lt_two_pow hhalf_lt hmask_lt
  generalize hp14 : (MemoryAir.Prim.scalar (.bitXor (.local 11) (.local 13))) = p14
  apply step_bind_memory (v := .scalar (.int false 32 xval)) (s' := after)
  · subst hp14; rw [← hxor_eq]; exact eval_bitXor_u (by simp [Control.Env.set]) hhalf_lt (by simp [Control.Env.set]) hmask_lt
  · exact uint_hasType hxor_lt
  have hzz : Scalar.normalize true 32 (xval : Int) = zigzagSigned 32 val := by
    rw [← hxor_eq, ← hmask_eq, ← hlsb_eq, ← hhalf_eq, zigzag_normalize (by omega) hu_lt, ← hu_eq]
    exact zigzagSigned_mod
  have ⟨hlo, hhi⟩ := zigzagSigned_in_range (w := 32) (v := val) (by omega)
  generalize hzz_eq : zigzagSigned 32 val = zz at hzz hlo hhi hret
  generalize hp15 : (MemoryAir.Prim.scalar (.cast .bitcast (.int true 32) (.local 14))) = p15
  apply step_bind_memory (v := .scalar (.int true 32 zz)) (s' := after)
  · subst hp15; rw [← hzz]; exact eval_bitcast_s (by simp [Control.Env.set]) hxor_lt
  · exact signed32_hasType hlo hhi
  generalize hp16 : (MemoryAir.Prim.wrapScalarError (.int true 32) protoErrors (.local 15)) = p16
  apply step_bind_memory (v := okI32 zz) (s' := after)
  · subst hp16; exact eval_wrapScalarError_ok (by simp [Control.Env.set]) rfl (signed32_valid hlo hhi)
  · exact okI32_hasType hlo hhi
  apply step_ret (v := okI32 zz)
  · exact ref_eval_local (by simp [Control.Env.set]) (by simp [okI32, Value.valid, Scalar.Value.hasType, Scalar.Value.type, signed32_valid hlo hhi])
  · exact hret

private theorem varlong_ok_body {ctx : VC.Context} {env : MemoryAir.Env}
    {post : VC.Post} {errors : Exceptions} {after : State} {val : Nat}
    (hget5 : env 5 = some (okU64 val))
    (hval_lt : val < 2 ^ 64)
    (hret : post (.returned (okI64 (zigzagSigned 64 val))) after) :
    wp (VC.Action.code ctx
      (.bind 43 (.scalar .bool) (.memory (.testError false (.local 5))) <|
        .branch (.local 43)
          (.bind 6 (.errorValue .tag protoErrors) (.memory (.unwrapError false (.local 5))) <|
            .bind 7 (.errorScalar (.int true 64) protoErrors) (.memory (.wrapScalarError (.int true 64) protoErrors (.local 6))) <|
            .ret (.local 7))
          (.bind 9 (.scalar (.int false 64)) (.memory (.unwrapError true (.local 5))) <|
            .bind 10 (.scalar (.int false 64)) (.memory (.scalar (.shiftRight (.local 9) (.constant (.int false 6 1))))) <|
            .bind 11 (.scalar (.int false 64)) (.memory (.scalar (.bitAnd (.local 9) (.constant (.int false 64 1))))) <|
            .bind 12 (.scalar (.int false 64)) (.memory (.scalar (.arithmetic .sub .wrapping (.constant (.int false 64 0)) (.local 11)))) <|
            .bind 13 (.scalar (.int false 64)) (.memory (.scalar (.bitXor (.local 10) (.local 12)))) <|
            .bind 14 (.scalar (.int true 64)) (.memory (.scalar (.cast .bitcast (.int true 64) (.local 13)))) <|
            .bind 15 (.errorScalar (.int true 64) protoErrors) (.memory (.wrapScalarError (.int true 64) protoErrors (.local 14))) <|
            .ret (.local 15))) env)
      post errors after := by
  apply step_bind_memory (v := .scalar (.bool false)) (s' := after)
  · exact eval_testError_ok (sty := .int false 64) (errs := protoErrors) (sv := .int false 64 val) hget5 rfl (uint_scalar_valid hval_lt)
  · decide
  apply step_branch_false
  · exact ref_eval_local (by simp [Control.Env.set]) (by decide)
  apply step_bind_memory (v := .scalar (.int false 64 val)) (s' := after)
  · exact eval_unwrapError_ok (sty := .int false 64) (errs := protoErrors) (sv := .int false 64 val) (by simp [Control.Env.set, hget5]) rfl (uint_scalar_valid hval_lt)
  · exact uint_hasType hval_lt
  generalize hhalf_eq : val >>> 1 = half
  have hhalf_lt : half < 2 ^ 64 := by rw [← hhalf_eq, Nat.shiftRight_eq_div_pow]; omega
  generalize hp10 : (MemoryAir.Prim.scalar (.shiftRight (.local 9) (.constant (.int false 6 1)))) = p10
  apply step_bind_memory (v := .scalar (.int false 64 half)) (s' := after)
  · subst hp10; rw [← hhalf_eq]; exact eval_shiftRight1 (by simp [Control.Env.set]) hval_lt (by decide) (by decide) (by decide)
  · exact uint_hasType hhalf_lt
  generalize hlsb_eq : val &&& 1 = lsb
  have hlsb_lt : lsb < 2 ^ 64 := hlsb_eq ▸ nat_and_lt (by omega)
  generalize hp11 : (MemoryAir.Prim.scalar (.bitAnd (.local 9) (.constant (.int false 64 1)))) = p11
  apply step_bind_memory (v := .scalar (.int false 64 lsb)) (s' := after)
  · subst hp11; rw [← hlsb_eq]; exact eval_scalar_bitAnd_const (by simp [Control.Env.set]) hval_lt (by decide)
  · exact uint_hasType hlsb_lt
  generalize hmask_eq : (Scalar.normalize false 64 (0 - (lsb : Int))).toNat = mask
  have hmask_lt : mask < 2 ^ 64 := hmask_eq ▸ normalize_false_toNat_lt
  generalize hp12 : (MemoryAir.Prim.scalar (.arithmetic .sub .wrapping (.constant (.int false 64 0)) (.local 11))) = p12
  apply step_bind_memory (v := .scalar (.int false 64 mask)) (s' := after)
  · subst hp12; rw [← hmask_eq]; exact eval_sub_wrapping0 (by simp [Control.Env.set]) hlsb_lt
  · exact uint_hasType hmask_lt
  generalize hxor_eq : Nat.xor half mask = xval
  have hxor_lt : xval < 2 ^ 64 := hxor_eq ▸ Nat.xor_lt_two_pow hhalf_lt hmask_lt
  generalize hp13 : (MemoryAir.Prim.scalar (.bitXor (.local 10) (.local 12))) = p13
  apply step_bind_memory (v := .scalar (.int false 64 xval)) (s' := after)
  · subst hp13; rw [← hxor_eq]; exact eval_bitXor_u (by simp [Control.Env.set]) hhalf_lt (by simp [Control.Env.set]) hmask_lt
  · exact uint_hasType hxor_lt
  have hzz : Scalar.normalize true 64 (xval : Int) = zigzagSigned 64 val := by
    rw [← hxor_eq, ← hmask_eq, ← hlsb_eq, ← hhalf_eq]
    exact zigzag_normalize (by omega) hval_lt
  have ⟨hlo, hhi⟩ := zigzagSigned_in_range (w := 64) (v := val) (by omega)
  generalize hzz_eq : zigzagSigned 64 val = zz at hzz hlo hhi hret
  generalize hp14 : (MemoryAir.Prim.scalar (.cast .bitcast (.int true 64) (.local 13))) = p14
  apply step_bind_memory (v := .scalar (.int true 64 zz)) (s' := after)
  · subst hp14; rw [← hzz]; exact eval_bitcast_s (by simp [Control.Env.set]) hxor_lt
  · exact signed64_hasType hlo hhi
  generalize hp15 : (MemoryAir.Prim.wrapScalarError (.int true 64) protoErrors (.local 14)) = p15
  apply step_bind_memory (v := okI64 zz) (s' := after)
  · subst hp15; exact eval_wrapScalarError_ok (by simp [Control.Env.set]) rfl (signed64_valid hlo hhi)
  · exact okI64_hasType hlo hhi
  apply step_ret (v := okI64 zz)
  · exact ref_eval_local (by simp [Control.Env.set]) (by simp [okI64, Value.valid, Scalar.Value.hasType, Scalar.Value.type, signed64_valid hlo hhi])
  · exact hret

theorem varint_checked (state : State) (decId : Nat) (view : ByteArray.View)
    (bytes : Nat → BitVec 8) (pos : Nat)
    (dec : DecoderState state decId view bytes pos) :
    Triple (invoke Generated.functions Generated.FunctionId.fn_varint [decoderPtr decId])
      (fun before => before = state)
      (varintPost state decId view bytes pos)
      (fun fault _ => fault = .outOfMemory) := by
  have initialFrame := StackFrame.refl state dec.valid
  have decOlder := dec.older_dec
  have viewOlder := dec.older_view
  have lenBound := dec.lenBound
  change Triple (verify Generated.functions Generated.FunctionId.fn_varint [decoderPtr decId]
    (fun _ _ _ => True)) _ _ _
  rw [verify_at _ _ Generated.fn_varint rfl]
  dsimp only [Generated.fn_varint]
  machine_vcgen
  · -- main path: after prologue, call fn_uvarint
    clear_accepts
    change wp (invoke Generated.functions Generated.FunctionId.fn_uvarint _) _ _ _
    apply (uvarint_spec decId view bytes pos _ _ _).le_wp
    simp only [meet_prop_eq_and, iInf_prop_eq_forall, himp_prop_eq_imp, ofProp_prop_eq, uvarintContract]
    refine ⟨⟨?_, ?_⟩, ⟨?_, ?_⟩⟩
    · machine_normalize [usize, byte]
      air_reduce
    · machine_normalize [usize, byte]
      air_reduce; air_byte_prepare; air_record_prepare; decoder_prepare; air_reduce
      air_byte_finish (verbose := false) [
        → DecoderState.stack, → DecoderState.valid, → DecoderState.root,
        Value.hasType, Value.type, Value.valid]
    · intro result after hpost
      constructor
      · intro hty
        have ⟨hres, hstep1⟩ := hpost
        have hstepAll : DecoderStep decId state after := by
          refine (DecoderStep.of_stack ?_).trans hstep1
          machine_normalize [usize, byte]
          air_reduce; air_byte_prepare; air_record_prepare; decoder_prepare; air_reduce
          air_byte_finish (verbose := false) [
            → DecoderState.stack, → DecoderState.valid, → DecoderState.root,
            Value.hasType, Value.type, Value.valid]
        subst_vars
        cases hspec : uvarintSpec bytes view.length pos with
        | ok val endPos =>
          simp only [hspec] at hres
          rcases hres with ⟨hreq, hdec1⟩
          have hval_lt : val < 2 ^ 64 := uvarintSpec_val_lt hspec
          have ⟨hlo, hhi⟩ := zigzagSigned_in_range (w := 32) (v := val) (by omega)
          exact varint_ok_body (by simp [Control.Env.set, hreq]) hval_lt
            (finish_returned_scope (okI32_hasType hlo hhi) (by
              refine ⟨?_, hstepAll.cleanup_step⟩
              rw [hspec]
              exact ⟨rfl, hdec1.cleanup decOlder viewOlder⟩))
        | truncated endPos =>
          simp only [hspec] at hres
          rcases hres with ⟨rfl, hdec1⟩
          apply step_bind_memory (v := .scalar (.bool true)) (s' := after)
          · exact eval_testError_err (by rfl) (by decide)
          · decide
          apply step_branch_true
          · rfl
          apply step_bind_memory (v := .errorValue .tag protoErrors (some "Truncated")) (s' := after)
          · exact eval_unwrapError_err (by rfl) (by decide)
          · decide
          apply step_bind_memory (v := errI32Truncated) (s' := after)
          · exact eval_wrapScalarError_err (by rfl) (by decide)
          · decide
          apply step_ret (v := errI32Truncated)
          · exact ref_eval_local (by rfl) (by decide)
          · exact finish_returned_scope (by decide) (by
              refine ⟨?_, hstepAll.cleanup_step⟩
              rw [hspec]
              exact ⟨rfl, hdec1.cleanup decOlder viewOlder⟩)
        | overflow endPos =>
          simp only [hspec] at hres
          rcases hres with ⟨rfl, hdec1⟩
          apply step_bind_memory (v := .scalar (.bool true)) (s' := after)
          · exact eval_testError_err (by rfl) (by decide)
          · decide
          apply step_branch_true
          · rfl
          apply step_bind_memory (v := .errorValue .tag protoErrors (some "Overflow")) (s' := after)
          · exact eval_unwrapError_err (by rfl) (by decide)
          · decide
          apply step_bind_memory (v := errI32Overflow) (s' := after)
          · exact eval_wrapScalarError_err (by rfl) (by decide)
          · decide
          apply step_ret (v := errI32Overflow)
          · exact ref_eval_local (by rfl) (by decide)
          · exact finish_returned_scope (by decide) (by
              refine ⟨?_, hstepAll.cleanup_step⟩
              rw [hspec]
              exact ⟨rfl, hdec1.cleanup decOlder viewOlder⟩)
      · intro hnotty
        have ⟨hres, _⟩ := hpost
        cases hspec : uvarintSpec bytes view.length pos with
        | ok val endPos =>
          simp only [hspec] at hres; rcases hres with ⟨rfl, _⟩
          have := okU64_hasType_nat (uvarintSpec_val_lt hspec)
          simp_all
        | truncated endPos =>
          simp only [hspec] at hres; rcases hres with ⟨rfl, _⟩
          have : errU64Truncated.hasType (.errorScalar (.int false 64) protoErrors) = true := by decide
          simp_all
        | overflow endPos =>
          simp only [hspec] at hres; rcases hres with ⟨rfl, _⟩
          have : errU64Overflow.hasType (.errorScalar (.int false 64) protoErrors) = true := by decide
          simp_all
    · intro fault after hfault
      set_option experimental.vcgen true in vcgen (errorOnMissingSpec := false)
      all_goals air_conditions
      machine_normalize
      try rfl
  all_goals (
    machine_normalize [usize, byte]
    try (exact allocate_pointer_fault _ _ _ _ _ dec.valid (by assumption))
    try (exact False.elim (fresh_pointer_store_no_fault _ _ _ _ _ _ _ _ (by assumption) (by assumption)))
    try (
      try air_reduce
      try air_byte_prepare
      try air_record_prepare
      try decoder_prepare
      try air_reduce
      air_byte_finish (verbose := false) [
        → allocate_pointer_fault, → fresh_pointer_store_no_fault,
        → DecoderState.stack, → DecoderState.valid, → DecoderState.root,
        DecoderStep.of_stack,
        Value.hasType, Value.type, Value.valid]))

theorem varlong_checked (state : State) (decId : Nat) (view : ByteArray.View)
    (bytes : Nat → BitVec 8) (pos : Nat)
    (dec : DecoderState state decId view bytes pos) :
    Triple (invoke Generated.functions Generated.FunctionId.fn_varlong [decoderPtr decId])
      (fun before => before = state)
      (varlongPost state decId view bytes pos)
      (fun fault _ => fault = .outOfMemory) := by
  have initialFrame := StackFrame.refl state dec.valid
  have decOlder := dec.older_dec
  have viewOlder := dec.older_view
  have lenBound := dec.lenBound
  change Triple (verify Generated.functions Generated.FunctionId.fn_varlong [decoderPtr decId]
    (fun _ _ _ => True)) _ _ _
  rw [verify_at _ _ Generated.fn_varlong rfl]
  dsimp only [Generated.fn_varlong]
  machine_vcgen
  · -- main path: after prologue, call fn_uvarint
    clear_accepts
    change wp (invoke Generated.functions Generated.FunctionId.fn_uvarint _) _ _ _
    apply (uvarint_spec decId view bytes pos _ _ _).le_wp
    simp only [meet_prop_eq_and, iInf_prop_eq_forall, himp_prop_eq_imp, ofProp_prop_eq, uvarintContract]
    refine ⟨⟨?_, ?_⟩, ⟨?_, ?_⟩⟩
    · machine_normalize [usize, byte]
      air_reduce
    · machine_normalize [usize, byte]
      air_reduce; air_byte_prepare; air_record_prepare; decoder_prepare; air_reduce
      air_byte_finish (verbose := false) [
        → DecoderState.stack, → DecoderState.valid, → DecoderState.root,
        Value.hasType, Value.type, Value.valid]
    · intro result after hpost
      constructor
      · intro hty
        have ⟨hres, hstep1⟩ := hpost
        have hstepAll : DecoderStep decId state after := by
          refine (DecoderStep.of_stack ?_).trans hstep1
          machine_normalize [usize, byte]
          air_reduce; air_byte_prepare; air_record_prepare; decoder_prepare; air_reduce
          air_byte_finish (verbose := false) [
            → DecoderState.stack, → DecoderState.valid, → DecoderState.root,
            Value.hasType, Value.type, Value.valid]
        subst_vars
        cases hspec : uvarintSpec bytes view.length pos with
        | ok val endPos =>
          simp only [hspec] at hres
          rcases hres with ⟨hreq, hdec1⟩
          have hval_lt : val < 2 ^ 64 := uvarintSpec_val_lt hspec
          have ⟨hlo, hhi⟩ := zigzagSigned_in_range (w := 64) (v := val) (by omega)
          exact varlong_ok_body (by simp [Control.Env.set, hreq]) hval_lt
            (finish_returned_scope (okI64_hasType hlo hhi) (by
              refine ⟨?_, hstepAll.cleanup_step⟩
              rw [hspec]
              exact ⟨rfl, hdec1.cleanup decOlder viewOlder⟩))
        | truncated endPos =>
          simp only [hspec] at hres
          rcases hres with ⟨rfl, hdec1⟩
          apply step_bind_memory (v := .scalar (.bool true)) (s' := after)
          · exact eval_testError_err (by rfl) (by decide)
          · decide
          apply step_branch_true
          · rfl
          apply step_bind_memory (v := .errorValue .tag protoErrors (some "Truncated")) (s' := after)
          · exact eval_unwrapError_err (by rfl) (by decide)
          · decide
          apply step_bind_memory (v := errI64Truncated) (s' := after)
          · exact eval_wrapScalarError_err (by rfl) (by decide)
          · decide
          apply step_ret (v := errI64Truncated)
          · exact ref_eval_local (by rfl) (by decide)
          · exact finish_returned_scope (by decide) (by
              refine ⟨?_, hstepAll.cleanup_step⟩
              rw [hspec]
              exact ⟨rfl, hdec1.cleanup decOlder viewOlder⟩)
        | overflow endPos =>
          simp only [hspec] at hres
          rcases hres with ⟨rfl, hdec1⟩
          apply step_bind_memory (v := .scalar (.bool true)) (s' := after)
          · exact eval_testError_err (by rfl) (by decide)
          · decide
          apply step_branch_true
          · rfl
          apply step_bind_memory (v := .errorValue .tag protoErrors (some "Overflow")) (s' := after)
          · exact eval_unwrapError_err (by rfl) (by decide)
          · decide
          apply step_bind_memory (v := errI64Overflow) (s' := after)
          · exact eval_wrapScalarError_err (by rfl) (by decide)
          · decide
          apply step_ret (v := errI64Overflow)
          · exact ref_eval_local (by rfl) (by decide)
          · exact finish_returned_scope (by decide) (by
              refine ⟨?_, hstepAll.cleanup_step⟩
              rw [hspec]
              exact ⟨rfl, hdec1.cleanup decOlder viewOlder⟩)
      · intro hnotty
        have ⟨hres, _⟩ := hpost
        cases hspec : uvarintSpec bytes view.length pos with
        | ok val endPos =>
          simp only [hspec] at hres; rcases hres with ⟨rfl, _⟩
          have := okU64_hasType_nat (uvarintSpec_val_lt hspec)
          simp_all
        | truncated endPos =>
          simp only [hspec] at hres; rcases hres with ⟨rfl, _⟩
          have : errU64Truncated.hasType (.errorScalar (.int false 64) protoErrors) = true := by decide
          simp_all
        | overflow endPos =>
          simp only [hspec] at hres; rcases hres with ⟨rfl, _⟩
          have : errU64Overflow.hasType (.errorScalar (.int false 64) protoErrors) = true := by decide
          simp_all
    · intro fault after hfault
      set_option experimental.vcgen true in vcgen (errorOnMissingSpec := false)
      all_goals air_conditions
      machine_normalize
      try rfl
  all_goals (
    machine_normalize [usize, byte]
    try (exact allocate_pointer_fault _ _ _ _ _ dec.valid (by assumption))
    try (exact False.elim (fresh_pointer_store_no_fault _ _ _ _ _ _ _ _ (by assumption) (by assumption)))
    try (
      try air_reduce
      try air_byte_prepare
      try air_record_prepare
      try decoder_prepare
      try air_reduce
      air_byte_finish (verbose := false) [
        → allocate_pointer_fault, → fresh_pointer_store_no_fault,
        → DecoderState.stack, → DecoderState.valid, → DecoderState.root,
        DecoderStep.of_stack,
        Value.hasType, Value.type, Value.valid]))

end WireDecoders
