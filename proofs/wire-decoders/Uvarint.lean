import WireDecoders.U8v
import WireDecoders.StepHelpers

namespace WireDecoders
open Compiler.ZigAir Compiler.ZigAir.Memory MemoryCallMachine Std.WP Lean.Order
open MemoryAir.Verify
set_option maxRecDepth 32768
set_option maxHeartbeats 8000000

def u8vContract_any (decId : Nat) (view : ByteArray.View) (bytes : Nat → BitVec 8) :
    MemoryCallMachine.Contract Generated.functions Generated.FunctionId.fn_u8v where
  precondition := fun args state =>
    args = [decoderPtr decId] ∧ ∃ pos, DecoderState state decId view bytes pos
  postcondition := fun _ before result after =>
    ∀ pos, DecoderState before decId view bytes pos →
      (if pos < view.length then
        result = okU8 (bytes pos) ∧ DecoderState after decId view bytes (pos + 1)
      else
        result = errU8Truncated ∧ DecoderState after decId view bytes pos) ∧
      DecoderStep decId before after
  exceptions := fun _ _ fault _ => fault = .outOfMemory
  checked := by
    intro args state h fuel
    obtain ⟨rfl, pos0, dec0⟩ := h
    have obs := sound _ _ _ _ (u8v_checked state decId view bytes pos0 dec0) state rfl fuel
    exact MemoryCallMachine.Observes.mono _ _ _ _
      (fun result after hpost pos dec => by
        have heq := dec0.pos_unique dec
        subst heq
        exact hpost)
      (fun _ _ h => h) _ obs

theorem u8v_spec_any (decId : Nat) (view : ByteArray.View) (bytes : Nat → BitVec 8)
    (args : List Value) (post : MemoryCallMachine.Postcondition) (errors : FaultCondition) :
    Triple (invoke Generated.functions Generated.FunctionId.fn_u8v args)
      (fun state => ⌜(u8vContract_any decId view bytes).precondition args state⌝ ⊓
        ((⨅ result, ⨅ after, ⌜(u8vContract_any decId view bytes).postcondition args state result after⌝ ⇨ post result after) ⊓
         (⨅ fault, ⨅ after, ⌜(u8vContract_any decId view bytes).exceptions args state fault after⌝ ⇨ errors fault after)))
      post errors :=
  (u8vContract_any decId view bytes).apply args post errors

abbrev okU64 (v : Nat) : Value :=
  .errorScalar (.int false 64) protoErrors (.inr (.int false 64 v))

abbrev errU64Truncated : Value :=
  .errorScalar (.int false 64) protoErrors (.inl "Truncated")

abbrev errU64Overflow : Value :=
  .errorScalar (.int false 64) protoErrors (.inl "Overflow")

inductive UvarintResult where
  | ok (value : Nat) (endPos : Nat)
  | truncated (endPos : Nat)
  | overflow (endPos : Nat)
  deriving DecidableEq

def uvarintFrom (bytes : Nat → BitVec 8) (len pos acc k : Nat) : UvarintResult :=
  if pos < len then
    let b := (bytes pos).toNat
    if k = 9 then
      if b > 1 then .overflow (pos + 1)
      else .ok (acc ||| ((b <<< 63) % 2 ^ 64)) (pos + 1)
    else
      let acc' := acc ||| (((b &&& 0x7f) <<< (7 * k)) % 2 ^ 64)
      if b &&& 0x80 = 0 then .ok acc' (pos + 1)
      else if k < 9 then uvarintFrom bytes len (pos + 1) acc' (k + 1)
      else .overflow (pos + 1)
  else
    .truncated pos
termination_by 9 - k

abbrev uvarintSpec (bytes : Nat → BitVec 8) (len pos : Nat) : UvarintResult :=
  uvarintFrom bytes len pos 0 0

private theorem nat_lor_lt_pow2 {a b n : Nat} (ha : a < 2 ^ n) (hb : b < 2 ^ n) :
    a ||| b < 2 ^ n := by
  have h : (BitVec.ofNat n a ||| BitVec.ofNat n b).toNat < 2 ^ n := BitVec.isLt _
  simpa [BitVec.toNat_or, Nat.mod_eq_of_lt ha, Nat.mod_eq_of_lt hb] using h

theorem uvarintFrom_bounds (bytes : Nat → BitVec 8) (len pos acc k : Nat)
    (hk : k ≤ 9) (hacc : acc < 2 ^ 64) :
    match uvarintFrom bytes len pos acc k with
    | .ok v endPos =>
        v < 2 ^ 64 ∧ pos < endPos ∧ endPos ≤ len ∧ endPos ≤ pos + (10 - k)
    | .truncated endPos =>
        pos ≤ endPos ∧ endPos ≤ pos + (9 - k) ∧ (pos ≤ len → endPos = len)
    | .overflow endPos =>
        endPos = pos + (10 - k) ∧ endPos ≤ len ∧ (bytes (endPos - 1)).toNat > 1 := by
  rw [uvarintFrom]
  by_cases hlt : pos < len
  · simp only [hlt, ↓reduceIte]
    by_cases hk9 : k = 9
    · subst hk9
      simp only [↓reduceIte]
      by_cases hb : (bytes pos).toNat > 1
      · simp only [hb, ↓reduceIte]
        exact ⟨by simp, by omega, by simpa using hb⟩
      · simp only [hb, ↓reduceIte]
        exact ⟨nat_lor_lt_pow2 hacc (Nat.mod_lt _ (by decide)), by omega, by omega, by omega⟩
    · simp only [hk9, ↓reduceIte]
      have hacc' : acc ||| ((((bytes pos).toNat &&& 0x7f) <<< (7 * k)) % 2 ^ 64) < 2 ^ 64 :=
        nat_lor_lt_pow2 hacc (Nat.mod_lt _ (by decide))
      by_cases hstop : (bytes pos).toNat &&& 0x80 = 0
      · simp only [hstop, ↓reduceIte]
        exact ⟨hacc', by omega, by omega, by omega⟩
      · have hklt : k < 9 := by omega
        simp only [hstop, hklt, ↓reduceIte]
        have ih := uvarintFrom_bounds bytes len (pos + 1)
          (acc ||| ((((bytes pos).toNat &&& 0x7f) <<< (7 * k)) % 2 ^ 64)) (k + 1) (by omega) hacc'
        cases hr : uvarintFrom bytes len (pos + 1)
          (acc ||| ((((bytes pos).toNat &&& 0x7f) <<< (7 * k)) % 2 ^ 64)) (k + 1) with
        | ok v ep =>
          simp only [hr] at ih
          exact ⟨ih.1, by omega, ih.2.2.1, by omega⟩
        | truncated ep =>
          simp only [hr] at ih
          exact ⟨by omega, by omega, fun _ => ih.2.2 (by omega)⟩
        | overflow ep =>
          simp only [hr] at ih
          exact ⟨by omega, ih.2.1, ih.2.2⟩
  · simp only [hlt, ↓reduceIte]
    exact ⟨Nat.le_refl _, by omega, fun hle => by omega⟩
termination_by 9 - k

theorem uvarintSpec_bounds (bytes : Nat → BitVec 8) (len pos : Nat) :
    match uvarintSpec bytes len pos with
    | .ok v endPos => v < 2 ^ 64 ∧ pos < endPos ∧ endPos ≤ len ∧ endPos ≤ pos + 10
    | .truncated endPos => pos ≤ endPos ∧ endPos ≤ pos + 9 ∧ (pos ≤ len → endPos = len)
    | .overflow endPos => endPos = pos + 10 ∧ endPos ≤ len ∧ (bytes (pos + 9)).toNat > 1 := by
  have h := uvarintFrom_bounds bytes len pos 0 0 (by decide) (by decide)
  cases hr : uvarintSpec bytes len pos with
  | ok v ep => simpa [hr] using h
  | truncated ep => simpa [hr] using h
  | overflow ep =>
    simp only [hr] at h
    rcases h with ⟨rfl, hle, hb⟩
    exact ⟨rfl, hle, by simpa using hb⟩

def uvarintPost (state : State) (decId : Nat) (view : ByteArray.View)
    (bytes : Nat → BitVec 8) (pos : Nat) (result : Value) (after : State) : Prop :=
  (match uvarintSpec bytes view.length pos with
  | .ok v endPos => result = okU64 v ∧ DecoderState after decId view bytes endPos
  | .truncated endPos => result = errU64Truncated ∧ DecoderState after decId view bytes endPos
  | .overflow endPos => result = errU64Overflow ∧ DecoderState after decId view bytes endPos) ∧
  DecoderStep decId state after

def uvarintInv (state : State) (decId : Nat) (view : ByteArray.View)
    (bytes : Nat → BitVec 8) (initPos : Nat)
    (env : MemoryAir.Env) (cur : State) : Prop :=
  ∃ k acc curPos,
    k ≤ 9 ∧ acc < 2 ^ 64 ∧ curPos < addressLimit ∧
    uvarintFrom bytes view.length curPos acc k = uvarintSpec bytes view.length initPos ∧
    DecoderState cur decId view bytes curPos ∧
    DecoderStep decId state cur ∧
    state.nextId + 3 ≤ cur.nextId ∧
    env 3 = some (.pointer (.pointer false false (.pointer true false decoderType)) ⟨state.nextId, 0⟩) ∧
    env 4 = some (.pointer (.pointer true false (.scalar (.int false 64))) ⟨state.nextId + 1, 0⟩) ∧
    env 6 = some (.pointer (.pointer true false (.scalar (.int false 8))) ⟨state.nextId + 2, 0⟩) ∧
    load cur (.pointer (.pointer false false (.pointer true false decoderType)) ⟨state.nextId, 0⟩) = .ok (decoderPtr decId) ∧
    RootWritable cur (.scalar (.int false 64)) (state.nextId + 1) ∧
    load cur (.pointer (.pointer true false (.scalar (.int false 64))) ⟨state.nextId + 1, 0⟩) = .ok (.scalar (.int false 64 acc)) ∧
    RootWritable cur (.scalar (.int false 8)) (state.nextId + 2) ∧
    load cur (.pointer (.pointer true false (.scalar (.int false 8))) ⟨state.nextId + 2, 0⟩) = .ok (.scalar (.int false 8 (7 * k)))





theorem uvarintInv_load3 {s : State} {decId : Nat} {view : ByteArray.View}
    {bytes : Nat → BitVec 8} {initPos : Nat} {env : Nat → Option Value} {cur : State}
    (h : uvarintInv s decId view bytes initPos env cur) :
    env 3 = some (Value.pointer (.pointer false false (.pointer true false decoderType)) { allocation := s.nextId }) ∧
    load cur (Value.pointer (.pointer false false (.pointer true false decoderType)) { allocation := s.nextId }) =
      .ok (decoderPtr decId) := by
  rcases h with ⟨_, _, _, _, _, _, _, _, _, _, he3, _, _, hl3, _⟩
  exact ⟨he3, hl3⟩

theorem uvarintInv_elim {s : State} {decId : Nat} {view : ByteArray.View}
    {bytes : Nat → BitVec 8} {initPos : Nat} {env : Nat → Option Value} {cur : State}
    {P : Prop} (h : 9 = 9 ∧ uvarintInv s decId view bytes initPos env cur)
    (hk : ∀ (k acc curPos : Nat),
      k ≤ 9 → acc < 2 ^ 64 → curPos < addressLimit →
      uvarintFrom bytes view.length curPos acc k = uvarintSpec bytes view.length initPos →
      DecoderState cur decId view bytes curPos →
      DecoderStep decId s cur →
      s.nextId + 3 ≤ cur.nextId →
      env 3 = some (Value.pointer (.pointer false false (.pointer true false decoderType)) ⟨s.nextId, 0⟩) →
      env 4 = some (Value.pointer (.pointer true false (.scalar (.int false 64))) ⟨s.nextId + 1, 0⟩) →
      env 6 = some (Value.pointer (.pointer true false (.scalar (.int false 8))) ⟨s.nextId + 2, 0⟩) →
      load cur (Value.pointer (.pointer false false (.pointer true false decoderType)) ⟨s.nextId, 0⟩) =
        .ok (decoderPtr decId) →
      RootWritable cur (.scalar (.int false 64)) (s.nextId + 1) →
      load cur (Value.pointer (.pointer true false (.scalar (.int false 64))) ⟨s.nextId + 1, 0⟩) =
        .ok (.scalar (.int false 64 acc)) →
      RootWritable cur (.scalar (.int false 8)) (s.nextId + 2) →
      load cur (Value.pointer (.pointer true false (.scalar (.int false 8))) ⟨s.nextId + 2, 0⟩) =
        .ok (.scalar (.int false 8 (7 * k))) → P) : P := by
  rcases h with ⟨_, k, acc, curPos, h1, h2, h3, h4, h5, h6, h7, h8, h9, h10, h11, h12, h13, h14, h15⟩
  exact hk k acc curPos h1 h2 h3 h4 h5 h6 h7 h8 h9 h10 h11 h12 h13 h14 h15

theorem uvarintInv_arg_eq {decId : Nat} {env : MemoryAir.Env} {cur : State} {p v w : Value}
    (he2 : env 3 = some v) (hl2 : load cur v = .ok (decoderPtr decId))
    (hl1 : load cur p = .ok w) (he1 : env 3 = some p) :
    [w] = [decoderPtr decId] := by
  have hp : p = v := Option.some.inj (he1.symm.trans he2)
  subst hp
  have hw : w = decoderPtr decId := Except.ok.inj (hl1.symm.trans hl2)
  rw [hw]

open Lean Elab Tactic Meta in
elab "clear_accepts" : tactic => do
  let mvarId ← getMainGoal
  mvarId.withContext do
    if (← getMainTarget).isConstOf ``False then return
    let lctx ← getLCtx
    let mut g := mvarId
    for decl in lctx do
      if !decl.isImplementationDetail then
        let ty ← instantiateMVars decl.type
        if ty.getUsedConstants.contains ``Compiler.ZigAir.MemoryCallMachine.Function.accepts then
          g ← g.tryClear decl.fvarId
    replaceMainGoal [g]

local elab "subst_state" : tactic => do
  Lean.Elab.Tactic.withMainContext do
    let lctx ← Lean.getLCtx
    for decl in lctx do
      if !decl.isImplementationDetail then
        let ty ← Lean.instantiateMVars decl.type
        if let some (_, lhs, rhs) := ty.eq? then
          if lhs.isFVar && rhs.isFVar then
            if (← Lean.Meta.inferType lhs).isConstOf ``Compiler.ZigAir.Memory.State then
              let g ← Lean.Elab.Tactic.getMainGoal
              let (_, g') ← Lean.Meta.substCore g decl.fvarId false {} true
              Lean.Elab.Tactic.replaceMainGoal [g']
              return

private theorem u8_store_no_fault (state : State) (id : Nat) (val : Value) (fault : Fault)
    (valid : state.valid = true) (cap : RootWritable state (.scalar (.int false 8)) id)
    (typed : val.hasType (.scalar (.int false 8)) = true) :
    store state (.pointer (.pointer true false (.scalar (.int false 8))) ⟨id, 0⟩) val ≠ .error fault :=
  RootWritable.store_no_fault state (.scalar (.int false 8)) id val ⟨1, 1⟩ fault valid cap typed rfl (by decide)

private theorem fresh_usize_store_no_fault (s s' : State) (val : Value) (fault : Fault) (id : Nat)
    (halloc : allocate s (.scalar (.int false 64)) = .ok (.pointer (.pointer true false (.scalar (.int false 64))) ⟨id, 0⟩, s'))
    (hid : s.nextId = id)
    (hfail : store s' (.pointer (.pointer true false (.scalar (.int false 64))) ⟨id, 0⟩) val = .error fault)
    (hty : val.hasType (.scalar (.int false 64)) = true) : False := by
  subst hid
  exact RootWritable.usize_store_no_fault s' s.nextId val fault (allocate_preserves_valid _ _ _ _ halloc)
    (RootWritable.allocated _ _ _ _ halloc) hty hfail

private theorem fresh_u8_store_no_fault (s s' : State) (val : Value) (fault : Fault) (id : Nat)
    (halloc : allocate s (.scalar (.int false 8)) = .ok (.pointer (.pointer true false (.scalar (.int false 8))) ⟨id, 0⟩, s'))
    (hid : s.nextId = id)
    (hfail : store s' (.pointer (.pointer true false (.scalar (.int false 8))) ⟨id, 0⟩) val = .error fault)
    (hty : val.hasType (.scalar (.int false 8)) = true) : False := by
  subst hid
  exact u8_store_no_fault s' s.nextId val fault (allocate_preserves_valid _ _ _ _ halloc)
    (RootWritable.allocated _ _ _ _ halloc) hty hfail

theorem uvarint_checked (state : State) (decId : Nat) (view : ByteArray.View)
    (bytes : Nat → BitVec 8) (pos : Nat)
    (dec : DecoderState state decId view bytes pos) :
    Triple (invoke Generated.functions Generated.FunctionId.fn_uvarint [decoderPtr decId])
      (fun before => before = state)
      (uvarintPost state decId view bytes pos)
      (fun fault _ => fault = .outOfMemory) := by
  have initialFrame := StackFrame.refl state dec.valid
  have decOlder := dec.older_dec
  have viewOlder := dec.older_view
  have lenBound := dec.lenBound
  change Triple (verify Generated.functions Generated.FunctionId.fn_uvarint [decoderPtr decId]
    (fun id env cur => id = 9 ∧ uvarintInv state decId view bytes pos env cur)) _ _ _
  rw [verify_at _ _ Generated.fn_uvarint rfl]
  dsimp only [Generated.fn_uvarint]
  machine_vcgen
  · -- vc1: loop entry
    clear_accepts
    machine_normalize [usize, byte]
    air_reduce
    air_byte_prepare
    air_record_prepare
    decoder_prepare
    air_reduce
    refine ⟨0, 0, pos, by decide, by decide, dec.posBound, rfl, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩
    all_goals try rfl
    all_goals try (simp only [Control.Env.set]; rfl)
    all_goals air_byte_finish (verbose := false) [
      → DecoderState.stack, → DecoderState.valid, → DecoderState.root,
      DecoderStep.of_stack, → fresh_pointer_store_no_fault,
      → RootWritable.allocated, → RootWritable.after_allocate, → RootWritable.stored, → RootWritable.stack,
      Value.hasType, Value.type, Value.valid]
  · -- vc2: loop body
    clear_accepts
    subst_state
    apply uvarintInv_elim (by assumption)
    intro k acc curPos hk hacc hposBound hspec hdec hstep hnid he3 he4 he6 hl3 hr4 hl4 hr6 hl6
    change wp (invoke Generated.functions Generated.FunctionId.fn_u8v _) _ _ _
    apply (u8v_spec_any decId view bytes _ _ _).le_wp
    simp only [meet_prop_eq_and, iInf_prop_eq_forall, himp_prop_eq_imp, ofProp_prop_eq, u8vContract_any]
    refine ⟨⟨?_, curPos, hdec⟩, ⟨?_, ?_⟩⟩
    · simp only [Control.Env.set] at *
      grind
    · intro result after hpost
      constructor
      · intro hty
        have ⟨hres, hstep1⟩ := hpost curPos hdec
        have hstepAll := hstep.trans hstep1
        have hnid1 : state.nextId + 3 ≤ after.nextId := Nat.le_trans hnid hstep1.nextId
        by_cases hfit : curPos < view.length
        · simp only [hfit, ↓reduceIte] at hres
          rcases hres with ⟨rfl, hdec1⟩
          let b : Nat := (bytes curPos).toNat
          have hb_lt : b < 256 := (bytes curPos).isLt
          have hpos1Bound : curPos + 1 < addressLimit := by omega
          have hl3' : load after (.pointer (.pointer false false (.pointer true false decoderType)) ⟨state.nextId, 0⟩) =
              .ok (decoderPtr decId) :=
            load_of_decoderStep hstep1 hdec.valid (by dsimp; omega) (by dsimp; omega) hl3
          have hl4' : load after (.pointer (.pointer true false (.scalar (.int false 64))) ⟨state.nextId + 1, 0⟩) =
              .ok (.scalar (.int false 64 acc)) :=
            load_of_decoderStep hstep1 hdec.valid (by dsimp; omega) (by dsimp; omega) hl4
          have hl6' : load after (.pointer (.pointer true false (.scalar (.int false 8))) ⟨state.nextId + 2, 0⟩) =
              .ok (.scalar (.int false 8 (7 * k))) :=
            load_of_decoderStep hstep1 hdec.valid (by dsimp; omega) (by dsimp; omega) hl6
          have hr4' : RootWritable after (.scalar (.int false 64)) (state.nextId + 1) :=
            RootWritable.of_decoderStep hr4 hstep1 (by omega) (by omega)
          have hr6' : RootWritable after (.scalar (.int false 8)) (state.nextId + 2) :=
            RootWritable.of_decoderStep hr6 hstep1 (by omega) (by omega)
          have h7k8 : 7 * k < 2 ^ 8 := by show 7 * k < 256; omega
          -- testError false (.local 13) = false
          apply step_bind_memory (v := .scalar (.bool false)) (s' := after)
          · exact eval_testError_ok (sv := .int false 8 b) (by rfl) rfl (uint_scalar_valid (w := 8) hb_lt)
          · decide
          apply step_branch_false
          · rfl
          -- unwrapError true (.local 13) = u8 b
          apply step_bind_memory (v := .scalar (.int false 8 b)) (s' := after)
          · exact eval_unwrapError_ok (sv := .int false 8 b) (by rfl) rfl (uint_scalar_valid (w := 8) hb_lt)
          · exact uint_hasType (w := 8) hb_lt
          -- block 18: if shift == 63
          apply step_block
          -- bind 19: load (.local 6) = 7 * k
          apply step_bind_memory (v := .scalar (.int false 8 (7 * k))) (s' := after)
          · exact eval_load (by simp [Control.Env.set, he6]) rfl hl6'
          · exact uint_hasType (w := 8) h7k8
          -- bind 20: 7 * k == 63
          apply step_bind_memory (v := .scalar (.bool (decide (7 * k = 63)))) (s' := after)
          · exact eval_scalar_cmp_eq_const (by simp [Control.Env.set]) (w := 8) h7k8 (by decide)
          · exact bool_hasType _
          by_cases hk9 : k = 9
          · -- k = 9 (shift == 63)
            have h63 : decide (7 * k = 63) = true := by simp [hk9]
            rw [h63]
            apply step_branch_true
            · rfl
            -- block 21: if b > 1
            apply step_block
            apply step_bind_memory (v := .scalar (.bool (decide (b > 1)))) (s' := after)
            · exact eval_scalar_cmp_gt_const (by simp [Control.Env.set]) (w := 8) hb_lt (by decide)
            · exact bool_hasType _
            by_cases hb1 : b > 1
            · -- Overflow on 10th byte
              have hgt : decide (b > 1) = true := by simp [hb1]
              rw [hgt]
              apply step_branch_true
              · rfl
              apply step_ret (v := errU64Overflow)
              · rfl
              apply finish_return_block
              apply finish_return_block
              apply finish_return_loop
              apply finish_returned_scope
              · decide
              · have hspecOv : uvarintSpec bytes view.length pos = .overflow (curPos + 1) := by
                  rw [← hspec]; unfold uvarintFrom; simp [hfit, hk9, b, hb1]
                simp only [uvarintPost, hspecOv]
                exact ⟨⟨trivial, hdec1.cleanup decOlder viewOlder⟩, hstepAll.cleanup_step⟩
            · -- Valid 10th byte (b ≤ 1)
              have hgt : decide (b > 1) = false := by simp [hb1]
              rw [hgt]
              apply step_branch_false
              · rfl
              apply step_jump (v := .scalar .unit)
              · rfl
              apply finish_jump_block (by decide)
              -- bind 26: load (.local 4) = acc
              apply step_bind_memory (v := .scalar (.int false 64 acc)) (s' := after)
              · exact eval_load (by simp [Control.Env.set, he4]) rfl hl4'
              · exact uint_hasType (w := 64) hacc
              -- bind 27: cast u64 b
              have hb64 : b < 2 ^ 64 := by omega
              apply step_bind_memory (v := .scalar (.int false 64 b)) (s' := after)
              · exact eval_scalar_cast_unchecked (by simp [Control.Env.set]) (w1 := 8) (w2 := 64) hb_lt hb64
              · exact uint_hasType (w := 64) hb64
              -- bind 28: b <<< 63 (mod 2^64)
              have hhi_lt : (b <<< 63) % 2 ^ 64 < 2 ^ 64 := Nat.mod_lt _ (by omega)
              generalize hhi_eq : (b <<< 63) % 2 ^ 64 = hi at hhi_lt ⊢
              generalize hp28 : (MemoryAir.Prim.scalar (.shiftLeft (.local 27) (.constant (.int false 6 63)))) = p28
              apply step_bind_memory (v := .scalar (.int false 64 hi)) (s' := after)
              · subst hp28; rw [← hhi_eq]
                exact eval_scalar_shiftLeft_u64_const (by simp [Control.Env.set]) hb64 (by decide)
              · exact uint_hasType (w := 64) hhi_lt
              -- bind 29: acc ||| hi
              have hres_lt : (acc ||| hi) < 2 ^ 64 := nat_lor_lt_pow2 hacc hhi_lt
              generalize hres_eq : (acc ||| hi) = resVal at hres_lt ⊢
              generalize hp29 : (MemoryAir.Prim.scalar (.bitOr (.local 26) (.local 28))) = p29
              apply step_bind_memory (v := .scalar (.int false 64 resVal)) (s' := after)
              · subst hp29; rw [← hres_eq]
                exact eval_scalar_bitOr (by simp [Control.Env.set]) (w := 64) hacc (by simp [Control.Env.set]) hhi_lt
              · exact uint_hasType (w := 64) hres_lt
              -- bind 30: wrapScalarError
              generalize hp30 : (MemoryAir.Prim.wrapScalarError (.int false 64) protoErrors (.local 29)) = p30
              apply step_bind_memory (v := okU64 resVal) (s' := after)
              · subst hp30
                exact eval_wrapScalarError_ok (by simp [Control.Env.set]) rfl (uint_scalar_valid (w := 64) hres_lt)
              · exact okU64_hasType_nat hres_lt
              -- ret (.local 30)
              generalize hr30 : (MemoryAir.Ref.local 30) = r30
              apply step_ret (v := okU64 resVal)
              · subst hr30
                exact ref_eval_local (by simp [Control.Env.set]) (okU64_valid hres_lt)
              apply finish_return_block
              apply finish_return_loop
              apply finish_returned_scope
              · exact okU64_hasType_nat hres_lt
              · have hspecOk : uvarintSpec bytes view.length pos = .ok resVal (curPos + 1) := by
                  rw [← hspec]; unfold uvarintFrom; simp [hfit, hk9, b, hb1, ← hres_eq, ← hhi_eq]
                simp only [uvarintPost, hspecOk]
                exact ⟨⟨trivial, hdec1.cleanup decOlder viewOlder⟩, hstepAll.cleanup_step⟩
          · -- k < 9 (shift < 63)
            have h63 : decide (7 * k = 63) = false := by simp; omega
            rw [h63]
            apply step_branch_false
            · rfl
            apply step_jump (v := .scalar .unit)
            · rfl
            apply finish_jump_block (by decide)
            -- bind 34: load (.local 4) = acc
            apply step_bind_memory (v := .scalar (.int false 64 acc)) (s' := after)
            · exact eval_load (by simp [Control.Env.set, he4]) rfl hl4'
            · exact uint_hasType (w := 64) hacc
            -- bind 35: b &&& 127
            let lo : Nat := b &&& 0x7f
            have hlo_lt : lo < 256 := nat_and_lt (w := 8) (by decide)
            apply step_bind_memory (v := .scalar (.int false 8 lo)) (s' := after)
            · exact eval_scalar_bitAnd_const (by simp [Control.Env.set]) (w := 8) hb_lt (by decide)
            · exact uint_hasType (w := 8) hlo_lt
            -- bind 36: cast u64 lo
            have hlo64 : lo < 2 ^ 64 := by omega
            apply step_bind_memory (v := .scalar (.int false 64 lo)) (s' := after)
            · exact eval_scalar_cast_unchecked (by simp [Control.Env.set]) (w1 := 8) (w2 := 64) hlo_lt hlo64
            · exact uint_hasType (w := 64) hlo64
            -- bind 37: load (.local 6) = 7 * k
            apply step_bind_memory (v := .scalar (.int false 8 (7 * k))) (s' := after)
            · exact eval_load (by simp [Control.Env.set, he6]) rfl hl6'
            · exact uint_hasType (w := 8) h7k8
            -- bind 38: cast u6 (7 * k)
            have h7k6 : 7 * k < 2 ^ 6 := by show 7 * k < 64; omega
            apply step_bind_memory (v := .scalar (.int false 6 (7 * k))) (s' := after)
            · exact eval_scalar_cast_unchecked (by simp [Control.Env.set]) (w1 := 8) (w2 := 6) h7k8 h7k6
            · exact uint_hasType (w := 6) h7k6
            -- bind 39: lo <<< (7 * k) (mod 2^64)
            have hsh_lt : (lo <<< (7 * k)) % 2 ^ 64 < 2 ^ 64 := Nat.mod_lt _ (by omega)
            generalize hsh_eq : (lo <<< (7 * k)) % 2 ^ 64 = shifted at hsh_lt ⊢
            generalize hp39 : (MemoryAir.Prim.scalar (.shiftLeft (.local 36) (.local 38))) = p39
            apply step_bind_memory (v := .scalar (.int false 64 shifted)) (s' := after)
            · subst hp39; rw [← hsh_eq]
              exact eval_scalar_shiftLeft_u64 (by simp [Control.Env.set]) hlo64 (by simp [Control.Env.set]) (by omega)
            · exact uint_hasType (w := 64) hsh_lt
            -- bind 40: acc ||| shifted
            have hacc'_lt : (acc ||| shifted) < 2 ^ 64 := nat_lor_lt_pow2 hacc hsh_lt
            generalize hacc'_eq : (acc ||| shifted) = acc' at hacc'_lt ⊢
            generalize hp40 : (MemoryAir.Prim.scalar (.bitOr (.local 34) (.local 39))) = p40
            apply step_bind_memory (v := .scalar (.int false 64 acc')) (s' := after)
            · subst hp40; rw [← hacc'_eq]
              exact eval_scalar_bitOr (by simp [Control.Env.set]) (w := 64) hacc (by simp [Control.Env.set]) hsh_lt
            · exact uint_hasType (w := 64) hacc'_lt
            -- bind 41: store (.local 4) acc'
            obtain ⟨s4, hs4⟩ := RootWritable.store_ok hdec1.valid hr4' (by rfl) (by decide) (uint_hasType (w := 64) hacc'_lt)
            have hdec4 : DecoderState s4 decId view bytes (curPos + 1) :=
              hdec1.of_local_store (by omega) (by omega) hs4
            have hstep4 : DecoderStep decId state s4 :=
              hstepAll.of_local_store (by omega) hs4
            have hnid4 : state.nextId + 3 ≤ s4.nextId := by
              have := (store_root_lookup_ne hs4 (by omega : state.nextId ≠ state.nextId + 1)).2
              omega
            have hl4_s4 : load s4 (.pointer (.pointer true false (.scalar (.int false 64))) ⟨state.nextId + 1, 0⟩) =
                .ok (.scalar (.int false 64 acc')) :=
              load_after_store after _ _ s4 hs4
            generalize hp41 : (MemoryAir.Prim.store (.local 4) (.local 40)) = p41
            apply step_bind_memory (v := .scalar .unit) (s' := s4)
            · subst hp41
              exact eval_store (by simp [Control.Env.set, he4]) rfl (by simp [Control.Env.set]) (uint_valid hacc'_lt) hs4
            · decide
            -- block 42: if (b &&& 0x80) == 0
            apply step_block
            let hiBit : Nat := b &&& 0x80
            have hhiBit_lt : hiBit < 256 := nat_and_lt (w := 8) (by decide)
            generalize hp43 : (MemoryAir.Prim.scalar (.bitAnd (.local 17) (.constant (.int false 8 128)))) = p43
            apply step_bind_memory (v := .scalar (.int false 8 hiBit)) (s' := s4)
            · subst hp43
              exact eval_scalar_bitAnd_const (by simp [Control.Env.set]) (w := 8) hb_lt (by decide)
            · exact uint_hasType (w := 8) hhiBit_lt
            generalize hp44 : (MemoryAir.Prim.scalar (.comparison .eq (.local 43) (.constant (.int false 8 0)))) = p44
            apply step_bind_memory (v := .scalar (.bool (decide (hiBit = 0)))) (s' := s4)
            · subst hp44
              exact eval_scalar_cmp_eq_const (by simp [Control.Env.set]) (w := 8) hhiBit_lt (by decide)
            · exact bool_hasType _
            by_cases hdone : hiBit = 0
            · -- Terminating byte
              have hz : decide (hiBit = 0) = true := by simp [hdone]
              rw [hz]
              apply step_branch_true
              · rfl
              generalize hp46 : (MemoryAir.Prim.load (.local 4)) = p46
              apply step_bind_memory (v := .scalar (.int false 64 acc')) (s' := s4)
              · subst hp46
                exact eval_load (by simp [Control.Env.set, he4]) rfl hl4_s4
              · exact uint_hasType (w := 64) hacc'_lt
              generalize hp46 : (MemoryAir.Prim.wrapScalarError (.int false 64) protoErrors (.local 45)) = p46
              apply step_bind_memory (v := okU64 acc') (s' := s4)
              · subst hp46
                exact eval_wrapScalarError_ok (by simp [Control.Env.set]) rfl (uint_scalar_valid (w := 64) hacc'_lt)
              · exact okU64_hasType_nat hacc'_lt
              generalize hr46 : (MemoryAir.Ref.local 46) = r46
              apply step_ret (v := okU64 acc')
              · subst hr46
                exact ref_eval_local (by simp [Control.Env.set]) (okU64_valid hacc'_lt)
              apply finish_return_block
              apply finish_return_loop
              apply finish_returned_scope
              · exact okU64_hasType_nat hacc'_lt
              · have hspecOk : uvarintSpec bytes view.length pos = .ok acc' (curPos + 1) := by
                  rw [← hspec]; unfold uvarintFrom; simp [hfit, hk9, b, lo, ← hsh_eq, ← hacc'_eq, hiBit, hdone]
                simp only [uvarintPost, hspecOk]
                exact ⟨⟨trivial, hdec4.cleanup decOlder viewOlder⟩, hstep4.cleanup_step⟩
            · -- Continuation byte: shift += 7 and repeat 9
              have hz : decide (hiBit = 0) = false := by simp [hdone]
              rw [hz]
              apply step_branch_false
              · rfl
              apply step_jump (v := .scalar .unit)
              · rfl
              apply finish_jump_block (by decide)
              have hl3_s4 : load s4 (.pointer (.pointer false false (.pointer true false decoderType)) ⟨state.nextId, 0⟩) =
                  .ok (decoderPtr decId) :=
                load_of_lookup_eq hdec1.valid hdec4.valid (store_root_lookup_ne hs4 (by omega : state.nextId ≠ state.nextId + 1)).1 hl3'
              have hl6_s4 : load s4 (.pointer (.pointer true false (.scalar (.int false 8))) ⟨state.nextId + 2, 0⟩) =
                  .ok (.scalar (.int false 8 (7 * k))) :=
                load_of_lookup_eq hdec1.valid hdec4.valid (store_root_lookup_ne hs4 (by omega : state.nextId + 2 ≠ state.nextId + 1)).1 hl6'
              have hr4_s4 : RootWritable s4 (.scalar (.int false 64)) (state.nextId + 1) :=
                RootWritable.stored _ _ _ _ _ _ hr4' hs4
              have hr6_s4 : RootWritable s4 (.scalar (.int false 8)) (state.nextId + 2) :=
                RootWritable.stored _ _ _ _ _ _ hr6' hs4
              -- bind 50: load (.local 6) = 7 * k
              generalize hp50 : (MemoryAir.Prim.load (.local 6)) = p50
              apply step_bind_memory (v := .scalar (.int false 8 (7 * k))) (s' := s4)
              · subst hp50
                exact eval_load (by simp [Control.Env.set, he6]) rfl hl6_s4
              · exact uint_hasType (w := 8) h7k8
              -- bind 51: 7 * k + 7 = 7 * (k + 1)
              have h7k : 7 * (k + 1) = 7 * k + 7 := by omega
              have h7k18 : 7 * k + 7 < 2 ^ 8 := by show 7 * k + 7 < 256; omega
              generalize hp51 : (MemoryAir.Prim.scalar (.arithmetic .add .unchecked (.local 50) (.constant (.int false 8 7)))) = p51
              apply step_bind_memory (v := .scalar (.int false 8 (7 * k + 7))) (s' := s4)
              · subst hp51
                exact eval_scalar_add_unchecked_const (by simp [Control.Env.set]) (w := 8) h7k8 (by decide) h7k18
              · exact uint_hasType (w := 8) h7k18
              -- bind 52: store (.local 6) (7 * k + 7)
              obtain ⟨s6, hs6⟩ := RootWritable.store_ok hdec4.valid hr6_s4 (by rfl) (by decide) (uint_hasType (w := 8) h7k18)
              have hdec6 : DecoderState s6 decId view bytes (curPos + 1) :=
                hdec4.of_local_store (by omega) (by omega) hs6
              have hstep6 : DecoderStep decId state s6 :=
                hstep4.of_local_store (by omega) hs6
              have hnid6 : state.nextId + 3 ≤ s6.nextId := by
                have := (store_root_lookup_ne hs6 (by omega : state.nextId ≠ state.nextId + 2)).2
                omega
              generalize hp52 : (MemoryAir.Prim.store (.local 6) (.local 51)) = p52
              apply step_bind_memory (v := .scalar .unit) (s' := s6)
              · subst hp52
                exact eval_store (by simp [Control.Env.set, he6]) rfl (by simp [Control.Env.set]) (uint_valid (w := 8) h7k18) hs6
              · decide
              -- repeat 9
              apply step_repeat
              apply finish_repeat_loop
              refine ⟨rfl, k + 1, acc', curPos + 1, by omega, hacc'_lt, hpos1Bound, ?_,
                hdec6, hstep6, hnid6, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩
              · have hk_lt9 : k < 9 := by omega
                rw [← hspec]; conv => rhs; unfold uvarintFrom
                simp [hfit, hk9, hk_lt9, b, lo, ← hsh_eq, ← hacc'_eq, hiBit, hdone]
              · simp [Control.Env.set, he3]
              · simp [Control.Env.set, he4]
              · simp [Control.Env.set, he6]
              · exact load_of_lookup_eq hdec4.valid hdec6.valid (store_root_lookup_ne hs6 (by omega : state.nextId ≠ state.nextId + 2)).1 hl3_s4
              · exact RootWritable.stored _ _ _ _ _ _ hr4_s4 hs6
              · exact load_of_lookup_eq hdec4.valid hdec6.valid (store_root_lookup_ne hs6 (by omega : state.nextId + 1 ≠ state.nextId + 2)).1 hl4_s4
              · exact RootWritable.stored _ _ _ _ _ _ hr6_s4 hs6
              · have h7k_int : (7 : Int) * ↑(k + 1) = ↑(7 * k + 7) := by omega
                rw [h7k_int]
                exact load_after_store s4 _ _ s6 hs6
        · simp only [hfit, ↓reduceIte] at hres
          rcases hres with ⟨rfl, hdec1⟩
          have hspecTrunc : uvarintSpec bytes view.length pos = .truncated curPos := by
            rw [← hspec]; unfold uvarintFrom; simp [hfit]
          apply step_bind_memory (v := .scalar (.bool true)) (s' := after)
          · rfl
          · decide
          apply step_branch_true
          · rfl
          apply step_bind_memory (v := .errorValue .tag protoErrors "Truncated") (s' := after)
          · rfl
          · decide
          apply step_bind_memory (v := errU64Truncated) (s' := after)
          · rfl
          · decide
          apply step_ret (v := errU64Truncated)
          · rfl
          apply finish_return_loop
          apply finish_returned_scope
          · decide
          · simp only [uvarintPost, hspecTrunc]
            exact ⟨⟨trivial, hdec1.cleanup decOlder viewOlder⟩, hstepAll.cleanup_step⟩
      · intro hbad
        have ⟨hres, _⟩ := hpost curPos hdec
        by_cases hfit : curPos < view.length
        · simp only [hfit, ↓reduceIte] at hres
          rcases hres with ⟨rfl, _⟩
          have := okU8_hasType (bytes curPos)
          simp_all
        · simp only [hfit, ↓reduceIte] at hres
          rcases hres with ⟨rfl, _⟩
          have : errU8Truncated.hasType (.errorScalar (.int false 8) protoErrors) = true := by decide
          simp_all
    · intro fault after hfault
      set_option experimental.vcgen true in vcgen (errorOnMissingSpec := false)
      all_goals air_conditions
      machine_normalize
      try rfl
  all_goals (
    machine_normalize [usize, byte]
    try (
      apply uvarintInv_elim ⟨rfl, by assumption⟩
      intro _ _ _ _ _ _ _ _ _ _ he3 _ _ hl3 _ _ _ _
      simp_all [decoderPtr, decoderType, Value.hasType, Value.type, Value.valid]; try decide; done)
    try (exact allocate_pointer_fault _ _ _ _ _ dec.valid (by assumption))
    try (exact False.elim (fresh_pointer_store_no_fault _ _ _ _ _ _ _ _ (by assumption) (by assumption)))
    try (exact False.elim (fresh_usize_store_no_fault _ _ _ _ _ (by assumption) rfl (by assumption) (by decide)))
    try (exact False.elim (fresh_u8_store_no_fault _ _ _ _ _ (by assumption) rfl (by assumption) (by decide)))
    try (
      have hv1 := allocate_preserves_valid _ _ _ _ (by assumption)
      have hv2 := store_preserves_valid _ _ _ _ hv1 (by assumption)
      first
      | exact allocate_usize_fault _ _ hv2 (by assumption)
      | exact allocate_u8_fault _ _ hv2 (by assumption))
    try (
      try air_reduce
      try air_byte_prepare
      try air_record_prepare
      try decoder_prepare
      try air_reduce
      air_byte_finish (verbose := false) [
        → allocate_pointer_fault, → allocate_usize_fault, → allocate_u8_fault,
        → store_preserves_valid, → allocate_preserves_valid,
        → fresh_pointer_store_no_fault, → DecoderState.stack, → DecoderState.valid, → DecoderState.root,
        → uvarintInv_load3, → RootWritable.allocated, → RootWritable.after_allocate, → RootWritable.stored,
        → RootWritable.stack, → RootWritable.store_no_fault, → RootWritable.usize_store_no_fault, → u8_store_no_fault,
        Value.hasType, Value.type, Value.valid]))

def uvarintContract (decId : Nat) (view : ByteArray.View) (bytes : Nat → BitVec 8) (pos : Nat) :
    MemoryCallMachine.Contract Generated.functions Generated.FunctionId.fn_uvarint where
  precondition := fun args state =>
    args = [decoderPtr decId] ∧ DecoderState state decId view bytes pos
  postcondition := fun _ before result after =>
    uvarintPost before decId view bytes pos result after
  exceptions := fun _ _ fault _ => fault = .outOfMemory
  checked := by
    intro args state h fuel
    obtain ⟨rfl, dec⟩ := h
    exact sound _ _ _ _ (uvarint_checked state decId view bytes pos dec) state rfl fuel

theorem uvarint_spec (decId : Nat) (view : ByteArray.View) (bytes : Nat → BitVec 8) (pos : Nat)
    (args : List Value) (post : MemoryCallMachine.Postcondition) (errors : FaultCondition) :
    Triple (invoke Generated.functions Generated.FunctionId.fn_uvarint args)
      (fun state => ⌜(uvarintContract decId view bytes pos).precondition args state⌝ ⊓
        ((⨅ result, ⨅ after, ⌜(uvarintContract decId view bytes pos).postcondition args state result after⌝ ⇨ post result after) ⊓
         (⨅ fault, ⨅ after, ⌜(uvarintContract decId view bytes pos).exceptions args state fault after⌝ ⇨ errors fault after)))
      post errors :=
  (uvarintContract decId view bytes pos).apply args post errors

def uvarintContract_any (decId : Nat) (view : ByteArray.View) (bytes : Nat → BitVec 8) :
    MemoryCallMachine.Contract Generated.functions Generated.FunctionId.fn_uvarint where
  precondition := fun args state =>
    args = [decoderPtr decId] ∧ ∃ pos, DecoderState state decId view bytes pos
  postcondition := fun _ before result after =>
    ∀ pos, DecoderState before decId view bytes pos →
      uvarintPost before decId view bytes pos result after
  exceptions := fun _ _ fault _ => fault = .outOfMemory
  checked := by
    intro args state h fuel
    obtain ⟨rfl, pos0, dec0⟩ := h
    have obs := sound _ _ _ _ (uvarint_checked state decId view bytes pos0 dec0) state rfl fuel
    exact MemoryCallMachine.Observes.mono _ _ _ _
      (fun result after hpost pos dec => by
        have heq := dec0.pos_unique dec
        subst heq
        exact hpost)
      (fun _ _ h => h) _ obs

theorem uvarint_spec_any (decId : Nat) (view : ByteArray.View) (bytes : Nat → BitVec 8)
    (args : List Value) (post : MemoryCallMachine.Postcondition) (errors : FaultCondition) :
    Triple (invoke Generated.functions Generated.FunctionId.fn_uvarint args)
      (fun state => ⌜(uvarintContract_any decId view bytes).precondition args state⌝ ⊓
        ((⨅ result, ⨅ after, ⌜(uvarintContract_any decId view bytes).postcondition args state result after⌝ ⇨ post result after) ⊓
         (⨅ fault, ⨅ after, ⌜(uvarintContract_any decId view bytes).exceptions args state fault after⌝ ⇨ errors fault after)))
      post errors :=
  (uvarintContract_any decId view bytes).apply args post errors

end WireDecoders
