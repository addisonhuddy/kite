import WireDecoders.Uvarint
import WireDecoders.Need

namespace WireDecoders

open Compiler.ZigAir
open Compiler.ZigAir.Memory
open Compiler.ZigAir.MemoryCallMachine
open MemoryAir.Verify
open Std.WP Lean.Order

set_option maxRecDepth 131072
set_option maxHeartbeats 800000

/-- Pure result of decoding a Kafka flexible-version tagged-fields buffer. -/
inductive TagBufferResult where
  | ok (endPos : Nat)
  | truncated (endPos : Nat)
  | overflow (endPos : Nat)
  deriving DecidableEq, Repr

/-- Pure recursive specification of the `tagBuffer` loop over `remaining` tagged fields. -/
def tagBufferLoopSpec (bytes : Nat → BitVec 8) (bufLen : Nat) : Nat → Nat → TagBufferResult
  | 0, pos => .ok pos
  | remaining + 1, pos =>
    match uvarintSpec bytes bufLen pos with
    | .truncated p1 => .truncated p1
    | .overflow p1 => .overflow p1
    | .ok _ p1 =>
      match uvarintSpec bytes bufLen p1 with
      | .truncated p2 => .truncated p2
      | .overflow p2 => .overflow p2
      | .ok size p2 =>
        if p2 ≤ bufLen ∧ size ≤ bufLen - p2 then
          tagBufferLoopSpec bytes bufLen remaining (p2 + size)
        else
          .truncated p2

/-- Pure specification of `Decoder.tagBuffer`. -/
def tagBufferSpec (bytes : Nat → BitVec 8) (bufLen pos : Nat) : TagBufferResult :=
  match uvarintSpec bytes bufLen pos with
  | .truncated p1 => .truncated p1
  | .overflow p1 => .overflow p1
  | .ok count p1 => tagBufferLoopSpec bytes bufLen count p1

theorem tagBufferLoopSpec_bounds (bytes : Nat → BitVec 8) (bufLen : Nat) :
    ∀ remaining pos,
      match tagBufferLoopSpec bytes bufLen remaining pos with
      | .ok endPos => pos ≤ endPos ∧ (pos ≤ bufLen → endPos ≤ bufLen)
      | .truncated endPos => pos ≤ endPos ∧ (pos ≤ bufLen → endPos ≤ bufLen)
      | .overflow endPos => pos < endPos ∧ endPos ≤ bufLen := by
  intro remaining
  induction remaining with
  | zero =>
    intro pos
    simp [tagBufferLoopSpec]
  | succ rem ih =>
    intro pos
    unfold tagBufferLoopSpec
    have h1 := uvarintSpec_bounds bytes bufLen pos
    cases hu1 : uvarintSpec bytes bufLen pos with
    | truncated p1 =>
      simp only [hu1] at h1 ⊢
      exact ⟨h1.1, fun hle => by have := h1.2.2 hle; omega⟩
    | overflow p1 =>
      simp only [hu1] at h1 ⊢
      exact ⟨by omega, h1.2.1⟩
    | ok _ p1 =>
      simp only [hu1] at h1 ⊢
      have h2 := uvarintSpec_bounds bytes bufLen p1
      cases hu2 : uvarintSpec bytes bufLen p1 with
      | truncated p2 =>
        simp only [hu2] at h2 ⊢
        exact ⟨by omega, fun _ => by have := h2.2.2 h1.2.2.1; omega⟩
      | overflow p2 =>
        simp only [hu2] at h2 ⊢
        exact ⟨by omega, h2.2.1⟩
      | ok size p2 =>
        simp only [hu2] at h2 ⊢
        by_cases hfit : p2 ≤ bufLen ∧ size ≤ bufLen - p2
        · simp only [hfit]
          have hih := ih (p2 + size)
          cases hrec : tagBufferLoopSpec bytes bufLen rem (p2 + size) with
          | ok endPos =>
            simp only [hrec] at hih ⊢
            exact ⟨by omega, fun _ => hih.2 (by omega)⟩
          | truncated endPos =>
            simp only [hrec] at hih ⊢
            exact ⟨by omega, fun _ => hih.2 (by omega)⟩
          | overflow endPos =>
            simp only [hrec] at hih ⊢
            exact ⟨by omega, hih.2⟩
        · simp only [hfit, ↓reduceIte]
          exact ⟨by omega, fun _ => h2.2.2.1⟩

/-- Pure bounds, cursor monotonicity, and overflow theorem for `tagBuffer`. -/
theorem tagBufferSpec_bounds (bytes : Nat → BitVec 8) (bufLen pos : Nat) :
    match tagBufferSpec bytes bufLen pos with
    | .ok endPos => pos < endPos ∧ endPos ≤ bufLen
    | .truncated endPos => pos ≤ endPos ∧ (pos ≤ bufLen → endPos ≤ bufLen)
    | .overflow endPos => pos < endPos ∧ endPos ≤ bufLen := by
  unfold tagBufferSpec
  have h1 := uvarintSpec_bounds bytes bufLen pos
  cases hu1 : uvarintSpec bytes bufLen pos with
  | truncated p1 =>
    simp only [hu1] at h1 ⊢
    exact ⟨h1.1, fun hle => by have := h1.2.2 hle; omega⟩
  | overflow p1 =>
    simp only [hu1] at h1 ⊢
    exact ⟨by omega, h1.2.1⟩
  | ok count p1 =>
    simp only [hu1] at h1 ⊢
    have hloop := tagBufferLoopSpec_bounds bytes bufLen count p1
    cases hres : tagBufferLoopSpec bytes bufLen count p1 with
    | ok endPos =>
      simp only [hres] at hloop ⊢
      exact ⟨by omega, hloop.2 h1.2.2.1⟩
    | truncated endPos =>
      simp only [hres] at hloop ⊢
      exact ⟨by omega, fun _ => hloop.2 h1.2.2.1⟩
    | overflow endPos =>
      simp only [hres] at hloop ⊢
      exact ⟨by omega, hloop.2⟩

/-- Postcondition for `Decoder.tagBuffer`. -/
def tagBufferPost (state : State) (decId : Nat) (view : ByteArray.View)
    (bytes : Nat → BitVec 8) (pos : Nat) : Value → State → Prop :=
  fun result after =>
    (match tagBufferSpec bytes view.length pos with
      | .ok endPos => result = okUnit ∧ DecoderState after decId view bytes endPos
      | .truncated endPos => result = errTruncated ∧ DecoderState after decId view bytes endPos
      | .overflow endPos => result = errOverflow ∧ DecoderState after decId view bytes endPos) ∧
    DecoderStep decId state after

private theorem invoke_wp_mono {program : Program} {callee : Nat} {args : List Value}
    {resources : ResourcePolicy} {post post' : MemoryCallMachine.Postcondition}
    {errors errors' : FaultCondition} {s : State}
    (h : wp (invoke program callee args resources) post errors s)
    (hp : ∀ v s', post v s' → post' v s')
    (he : ∀ f s', errors f s' → errors' f s') :
    wp (invoke program callee args resources) post' errors' s :=
  fun fuel => MemoryCallMachine.Observes.mono _ _ _ _ hp he _ (h fuel)

private theorem generalize_code_env {ctx : VC.Context} {body : MemoryCallMachine.Code}
    {env : MemoryAir.Env} {post : VC.Post} {errors : FaultCondition} {s : State}
    (h : ∀ env', env' = env → wp (VC.Action.code ctx body env') post errors s) :
    wp (VC.Action.code ctx body env) post errors s :=
  h env rfl

private theorem eval_scalar_cmp_lt_u64 {args : List Value} {env : MemoryAir.Env} {s : State}
    {i1 i2 a b : Nat}
    (hget1 : env i1 = some (sizeVal a))
    (hget2 : env i2 = some (sizeVal b))
    (ha : a < 2 ^ 64) (hb : b < 2 ^ 64) :
    (MemoryAir.Prim.scalar (.comparison .lt (.local i1) (.local i2))).eval args env s =
      (.ok (.scalar (.bool (decide (a < b)))), s) := by
  have hva : Scalar.Value.valid (.int false 64 a) = true := uint_scalar_valid (w := 64) ha
  have hvb : Scalar.Value.valid (.int false 64 b) = true := uint_scalar_valid (w := 64) hb
  simp [MemoryAir.Prim.eval, MemoryAir.Prim.transition, MemoryAir.scalarEnv,
    Scalar.Prim.eval, Scalar.Ref.eval, Scalar.Comparison.eval,
    hget1, hget2, sizeVal, hva, hvb, bind, Except.bind]

private theorem eval_add_unchecked_locals {args : List Value} {env : MemoryAir.Env} {s : State}
    {id1 id2 w a b : Nat}
    (h1 : env id1 = some (.scalar (.int false w a)))
    (h2 : env id2 = some (.scalar (.int false w b)))
    (ha : a < 2 ^ w) (hb : b < 2 ^ w) (hsum : a + b < 2 ^ w) :
    (MemoryAir.Prim.scalar (.arithmetic .add .unchecked (.local id1) (.local id2))).eval args env s =
      (.ok (.scalar (.int false w (a + b))), s) := by
  have hva : (Scalar.Value.int false w a).valid = true := uint_scalar_valid ha
  have hvb : (Scalar.Value.int false w b).valid = true := uint_scalar_valid hb
  have hin : (Scalar.Ty.int false w).contains (a + b : Nat) = true := uint_scalar_valid hsum
  simp only [MemoryAir.Prim.eval, MemoryAir.Prim.transition, MemoryAir.scalarEnv,
    Scalar.Prim.eval, Scalar.Ref.eval, Scalar.Arithmetic.eval, Scalar.integer,
    h1, h2, hva, hvb, ↓reduceIte, bind, Except.bind]
  have hcast : ((a : Int) + (b : Int)) = ((a + b : Nat) : Int) := by omega
  simp only [hcast, hin, ↓reduceIte, and_self, reduceCtorEq]

private theorem eval_wrapError_result {args : List Value} {env : MemoryAir.Env} {s : State}
    {id : Nat} {errs : List String} {name : String}
    (hget : env id = some (.errorValue .tag errs (some name)))
    (hmem : name ∈ errs) :
    (MemoryAir.Prim.wrapError errs (.local id)).eval args env s =
      (.ok (.errorValue .result errs (some name)), s) := by
  simp [MemoryAir.Prim.eval, MemoryAir.Prim.transition, MemoryAir.Ref.eval, hget,
    Value.valid, hmem, Memory.wrapError, bind, Except.bind]

private theorem eval_unwrapError_result_err {args : List Value} {env : MemoryAir.Env} {s : State}
    {id : Nat} {errs : List String} {name : String}
    (hget : env id = some (.errorValue .result errs (some name)))
    (hmem : name ∈ errs) :
    (MemoryAir.Prim.unwrapError false (.local id)).eval args env s =
      (.ok (.errorValue .tag errs (some name)), s) := by
  simp [MemoryAir.Prim.eval, MemoryAir.Prim.transition, MemoryAir.Ref.eval, hget,
    Value.valid, hmem, Memory.unwrapError, bind, Except.bind]

private theorem eval_testError_result_ok {args : List Value} {env : MemoryAir.Env} {s : State}
    {id : Nat} {nonError : Bool} {errs : List String}
    (hget : env id = some (.errorValue .result errs none)) :
    (MemoryAir.Prim.testError nonError (.local id)).eval args env s =
      (.ok (.scalar (.bool nonError)), s) := by
  simp [MemoryAir.Prim.eval, MemoryAir.Prim.transition, MemoryAir.Ref.eval, hget,
    Value.valid, Memory.testError, bind, Except.bind]

private theorem eval_testError_result_err {args : List Value} {env : MemoryAir.Env} {s : State}
    {id : Nat} {nonError : Bool} {errs : List String} {name : String}
    (hget : env id = some (.errorValue .result errs (some name)))
    (hmem : name ∈ errs) :
    (MemoryAir.Prim.testError nonError (.local id)).eval args env s =
      (.ok (.scalar (.bool (!nonError))), s) := by
  simp [MemoryAir.Prim.eval, MemoryAir.Prim.transition, MemoryAir.Ref.eval, hget,
    Value.valid, hmem, Memory.testError, bind, Except.bind]

private theorem eval_unwrapError_result_ok {args : List Value} {env : MemoryAir.Env} {s : State}
    {id : Nat} {errs : List String}
    (hget : env id = some (.errorValue .result errs none)) :
    (MemoryAir.Prim.unwrapError true (.local id)).eval args env s =
      (.ok (.scalar .unit), s) := by
  simp [MemoryAir.Prim.eval, MemoryAir.Prim.transition, MemoryAir.Ref.eval, hget,
    Value.valid, Memory.unwrapError, bind, Except.bind]

private theorem eval_testError_scalar_err {args : List Value} {env : MemoryAir.Env} {s : State}
    {id : Nat} {nonError : Bool} {sty : Scalar.Ty} {errs : List String} {name : String}
    (hget : env id = some (.errorScalar sty errs (.inl name)))
    (hmem : name ∈ errs) :
    (MemoryAir.Prim.testError nonError (.local id)).eval args env s =
      (.ok (.scalar (.bool (!nonError))), s) := by
  simp [MemoryAir.Prim.eval, MemoryAir.Prim.transition, MemoryAir.Ref.eval, hget,
    Value.valid, hmem, Memory.testError, bind, Except.bind]

private theorem eval_unwrapError_scalar_err {args : List Value} {env : MemoryAir.Env} {s : State}
    {id : Nat} {sty : Scalar.Ty} {errs : List String} {name : String}
    (hget : env id = some (.errorScalar sty errs (.inl name)))
    (hmem : name ∈ errs) :
    (MemoryAir.Prim.unwrapError false (.local id)).eval args env s =
      (.ok (.errorValue .tag errs (some name)), s) := by
  simp [MemoryAir.Prim.eval, MemoryAir.Prim.transition, MemoryAir.Ref.eval, hget,
    Value.valid, hmem, Memory.unwrapError, bind, Except.bind]

private theorem pos_store_ok {s : State} {decId : Nat} {view : ByteArray.View}
    {bytes : Nat → BitVec 8} {pos newPos : Nat}
    (dec : DecoderState s decId view bytes pos) (hbound : newPos < addressLimit) :
    ∃ s', store s (.pointer (.pointer true false usize) ⟨decId, 16⟩) (sizeVal newPos) = .ok s' := by
  cases h : store s (.pointer (.pointer true false usize) ⟨decId, 16⟩) (sizeVal newPos) with
  | ok s' => exact ⟨s', rfl⟩
  | error f =>
    exact absurd h (posField.store_no_fault dec.valid dec.root (usize_typed newPos hbound))

private theorem store_other_lookup {s s' : State} {w m : Bool} {child : Ty} {addr : Address} {val : Value}
    (hvalid : s.valid = true)
    (hstore : store s (.pointer (.pointer w m child) addr) val = .ok s') :
    s'.valid = true ∧ s'.nextId = s.nextId ∧
    (∀ id, id ≠ addr.allocation → s'.heap.lookup id = s.heap.lookup id) := by
  have hval := store_preserves_valid _ _ _ _ hvalid hstore
  rcases store_success s (.pointer (.pointer w m child) addr) val s' hstore with
    ⟨_, _, address, _, cell, contents, hpeq, _, _, _, _, rfl⟩
  cases hpeq
  refine ⟨hval, rfl, fun id hne => ?_⟩
  change (Heap.replace s.heap addr.allocation _).lookup id = s.heap.lookup id
  induction s.heap with
  | nil => rfl
  | cons entry rest ih =>
    rcases entry with ⟨k, v⟩
    by_cases hk : k = addr.allocation
    · subst hk
      have hbeq : (addr.allocation == id) = false := beq_eq_false_iff_ne.mpr hne.symm
      simpa only [Heap.replace, Heap.lookup, List.map_cons, ↓reduceIte, List.find?_cons, hbeq] using ih
    · by_cases hkid : k = id
      · subst hkid
        simp only [Heap.replace, Heap.lookup, List.map_cons, hk, ↓reduceIte, List.find?_cons,
          beq_self_eq_true, Option.map_some]
      · have hbeq : (k == id) = false := beq_eq_false_iff_ne.mpr hkid
        simpa only [Heap.replace, Heap.lookup, List.map_cons, hk, ↓reduceIte, List.find?_cons, hbeq] using ih

private theorem store_preserves_rootWritable {s s' : State} {child : Ty} {id : Nat} {val : Value}
    (hroot : RootWritable s child id)
    (hstore : store s (.pointer (.pointer true false child) ⟨id, 0⟩) val = .ok s') :
    RootWritable s' child id := by
  obtain ⟨cell, hfound, hty, hperm⟩ := hroot
  rcases store_success s (.pointer (.pointer true false child) ⟨id, 0⟩) val s' hstore with
    ⟨_, _, address, _, cell', contents, hpeq, _, _, hacc, _, rfl⟩
  cases hpeq
  have hfound' : s.heap.lookup id = some cell' := (access_success_region _ _ _ _ _ hacc).1
  have hc : cell' = cell := Option.some.inj (hfound'.symm.trans hfound)
  subst cell'
  refine ⟨{ cell with cells := contents }, ?_, hty, hperm⟩
  change (Heap.replace s.heap id { cell with cells := contents }).lookup id = some { cell with cells := contents }
  clear hacc hfound' hstore
  revert hfound
  induction s.heap with
  | nil => intro hfound; simp [Heap.lookup] at hfound
  | cons entry rest ih =>
    intro hfound
    rcases entry with ⟨k, v⟩
    by_cases hk : k = id
    · subst hk
      simp only [Heap.replace, Heap.lookup, List.map_cons, ↓reduceIte, List.find?_cons,
        beq_self_eq_true, Option.map_some]
    · have hbeq : (k == id) = false := beq_eq_false_iff_ne.mpr hk
      simp only [Heap.lookup, List.find?_cons, hbeq] at hfound
      simpa only [Heap.replace, Heap.lookup, List.map_cons, hk, ↓reduceIte, List.find?_cons, hbeq] using ih hfound

private theorem u64_store_ok {s : State} {id : Nat} {v : Nat}
    (hvalid : s.valid = true) (hroot : RootWritable s usize id) (hv : v < 2 ^ 64) :
    ∃ s', store s (.pointer (.pointer true false usize) ⟨id, 0⟩) (sizeVal v) = .ok s' :=
  RootWritable.store_ok hvalid hroot rfl (by decide) (uint_hasType hv)

private theorem store_u64_preserves_decoder {s1 s2 : State} {decId locId : Nat}
    {view : ByteArray.View} {bytes : Nat → BitVec 8} {pos v : Nat}
    (dec : DecoderState s1 decId view bytes pos)
    (hneDec : locId ≠ decId) (hneView : locId ≠ view.address.allocation)
    (hstore : store s1 (.pointer (.pointer true false usize) ⟨locId, 0⟩) (sizeVal v) = .ok s2) :
    DecoderState s2 decId view bytes pos := by
  have ⟨hval, _, hother⟩ := store_other_lookup dec.valid hstore
  have hroot : RootWritable s2 decoderType decId := by
    obtain ⟨cell, hfound, hty, hperm⟩ := dec.root
    exact ⟨cell, (hother decId hneDec.symm).trans hfound, hty, hperm⟩
  have hreg : ByteArray.Region s2 view false := by
    obtain ⟨lay, cell, hfound, rest⟩ := dec.region
    exact ⟨lay, cell, (hother view.address.allocation hneView.symm).trans hfound, rest⟩
  have hcont : ByteArray.Represents s2 view bytes := by
    intro idx hidx
    exact load_of_lookup_eq dec.valid hval (hother view.address.allocation hneView.symm) (dec.contents idx hidx)
  have hdata := load_of_lookup_eq dec.valid hval (hother decId hneDec.symm) dec.dataLoad
  have hlen := load_of_lookup_eq dec.valid hval (hother decId hneDec.symm) dec.lenLoad
  have hpos := load_of_lookup_eq dec.valid hval (hother decId hneDec.symm) dec.posLoad
  exact ⟨hval, hroot, hreg, hcont, dec.disjoint, dec.posBound, hdata, hlen, hpos⟩

private theorem rootWritable_of_decoderStep {s1 s2 : State} {decId id : Nat} {ty : Ty}
    (hroot : RootWritable s1 ty id)
    (hstep : DecoderStep decId s1 s2)
    (hne : id ≠ decId) (hlt : id < s1.nextId) :
    RootWritable s2 ty id := by
  obtain ⟨cell, hfound, hty, hperm⟩ := hroot
  exact ⟨cell, (hstep.other id hne hlt).trans hfound, hty, hperm⟩

/-- Loop invariant for `fn_tagBuffer` at loop 13. -/
def tagBufferInv (state : State) (decId : Nat) (view : ByteArray.View)
    (bytes : Nat → BitVec 8) (pos : Nat) (env : MemoryAir.Env) (cur : State) : Prop :=
  ∃ count i curPos allocI,
    count < 2 ^ 64 ∧
    i ≤ count ∧
    state.nextId < allocI ∧
    allocI < cur.nextId ∧
    tagBufferSpec bytes view.length pos = tagBufferLoopSpec bytes view.length (count - i) curPos ∧
    DecoderState cur decId view bytes curPos ∧
    DecoderStep decId state cur ∧
    env 3 = some (.pointer (.pointer false false (.pointer true false decoderType)) ⟨state.nextId, 0⟩) ∧
    env 9 = some (sizeVal count) ∧
    env 10 = some (.pointer (.pointer true false usize) ⟨allocI, 0⟩) ∧
    load cur (.pointer (.pointer false false (.pointer true false decoderType)) ⟨state.nextId, 0⟩) =
      .ok (decoderPtr decId) ∧
    load cur (.pointer (.pointer true false usize) ⟨allocI, 0⟩) = .ok (sizeVal i) ∧
    RootWritable cur usize allocI

private theorem tagBuffer_after_need {ctx : VC.Context} {env : MemoryAir.Env}
    {post : VC.Post} {errors : FaultCondition}
    {state s3 : State} {decId allocI count i p2 size : Nat}
    {view : ByteArray.View} {bytes : Nat → BitVec 8}
    (hdec3 : DecoderState s3 decId view bytes p2)
    (hstep03 : DecoderStep decId state s3)
    (hcount_lt : count < 2 ^ 64)
    (hi_lt : i < count)
    (hallocI_gt : state.nextId < allocI)
    (hallocI_lt : allocI < s3.nextId)
    (hdecOlder : decId < state.nextId)
    (hviewOlder : view.address.allocation < state.nextId)
    (hp2_le : p2 ≤ view.length)
    (hsize_le : size ≤ view.length - p2)
    (hsize_lt : size < 2 ^ 64)
    (hload3 : load s3 (.pointer (.pointer false false (.pointer true false decoderType)) ⟨state.nextId, 0⟩) =
      .ok (decoderPtr decId))
    (hload10 : load s3 (.pointer (.pointer true false usize) ⟨allocI, 0⟩) = .ok (sizeVal i))
    (hroot10 : RootWritable s3 usize allocI)
    (hget3 : env 3 = some (.pointer (.pointer false false (.pointer true false decoderType)) ⟨state.nextId, 0⟩))
    (hget9 : env 9 = some (sizeVal count))
    (hget10 : env 10 = some (.pointer (.pointer true false usize) ⟨allocI, 0⟩))
    (hget29 : env 29 = some (sizeVal size))
    (hget35 : env 35 = some okUnit)
    (hjump : ∀ s5 env',
      DecoderState s5 decId view bytes (p2 + size) →
      DecoderStep decId state s5 →
      allocI < s5.nextId →
      env' 3 = some (.pointer (.pointer false false (.pointer true false decoderType)) ⟨state.nextId, 0⟩) →
      env' 9 = some (sizeVal count) →
      env' 10 = some (.pointer (.pointer true false usize) ⟨allocI, 0⟩) →
      load s5 (.pointer (.pointer false false (.pointer true false decoderType)) ⟨state.nextId, 0⟩) =
        .ok (decoderPtr decId) →
      load s5 (.pointer (.pointer true false usize) ⟨allocI, 0⟩) = .ok (sizeVal (i + 1)) →
      RootWritable s5 usize allocI →
      post (.jumped 14 (.scalar .unit) env') s5) :
    wp (VC.Action.code ctx
      (.bind 39 (.scalar .unit) (.memory (.unwrapError true (.local 35))) <|
       .bind 40 (.pointer true false decoderType) (.memory (.load (.local 3))) <|
       .bind 41 (.pointer true false usize) (.memory (.fieldPointer (.local 40) 16)) <|
       .bind 42 usize (.memory (.load (.local 41))) <|
       .bind 43 usize (.memory (.scalar (.cast .unchecked (.int false 64) (.local 29)))) <|
       .bind 44 usize (.memory (.scalar (.arithmetic .add .unchecked (.local 42) (.local 43)))) <|
       .bind 45 (.scalar .unit) (.memory (.store (.local 41) (.local 44))) <|
       .bind 47 usize (.memory (.load (.local 10))) <|
       .bind 48 usize (.memory (.scalar (.arithmetic .add .unchecked (.local 47) (.constant (.int false 64 1))))) <|
       .bind 49 (.scalar .unit) (.memory (.store (.local 10) (.local 48))) <|
       (.jump 14 (.constant (.scalar .unit)))) env)
      post errors s3 := by
  have hvlen : view.length < addressLimit := hdec3.lenBound
  have hp2_lt : p2 < 2 ^ 64 := Nat.lt_of_le_of_lt hp2_le hvlen
  have hsum_lim : p2 + size < addressLimit := Nat.lt_of_le_of_lt (by omega : p2 + size ≤ view.length) hvlen
  have hsum_lt : p2 + size < 2 ^ 64 := hsum_lim
  have hi_lt64 : i < 2 ^ 64 := by omega
  have hi1_lt64 : i + 1 < 2 ^ 64 := by omega
  apply step_bind_memory (v := .scalar .unit) (s' := s3)
  · exact eval_unwrapError_result_ok (errs := protoErrors) (by simpa [okUnit] using hget35)
  · rfl
  apply step_bind_memory (v := decoderPtr decId) (s' := s3)
  · exact eval_load (by simp [Control.Env.set, hget3]) rfl hload3
  · rfl
  apply step_bind_memory (v := .pointer (.pointer true false usize) ⟨decId, 16⟩) (s' := s3)
  · simp [MemoryAir.Prim.eval, MemoryAir.Prim.transition, MemoryAir.Ref.eval, Control.Env.set,
      Value.valid, decoder_field_pos s3 decId hdec3.valid hdec3.root, bind, Except.bind]
  · rfl
  generalize hv42 : sizeVal p2 = v42
  apply step_bind_memory (v := v42) (s' := s3)
  · subst hv42; exact eval_load (by simp [Control.Env.set]) rfl hdec3.posLoad
  · subst hv42; exact uint_hasType hp2_lt
  generalize hp43 : (MemoryAir.Prim.scalar (.cast .unchecked (.int false 64) (.local 29))) = p43
  generalize hv43 : sizeVal size = v43
  apply step_bind_memory (v := v43) (s' := s3)
  · subst hv43; subst hp43
    exact eval_scalar_cast_unchecked (w1 := 64) (w2 := 64)
      (by simp [Control.Env.set, hget29, sizeVal]) hsize_lt hsize_lt
  · subst hv43; exact uint_hasType hsize_lt
  generalize hp44 : (MemoryAir.Prim.scalar (.arithmetic .add .unchecked (.local 42) (.local 43))) = p44
  generalize hv44 : sizeVal (p2 + size) = v44
  apply step_bind_memory (v := v44) (s' := s3)
  · subst hv44; subst hp44; subst hv42; subst hv43
    exact eval_add_unchecked_locals (by simp [Control.Env.set, sizeVal])
      (by simp [Control.Env.set, sizeVal]) hp2_lt hsize_lt hsum_lt
  · subst hv44; exact uint_hasType hsum_lt
  obtain ⟨s4, hstorePos⟩ := pos_store_ok hdec3 hsum_lim
  have hdec4 : DecoderState s4 decId view bytes (p2 + size) :=
    hdec3.with_pos hsum_lim hstorePos
  have hstep34 : DecoderStep decId s3 s4 :=
    DecoderStep.of_pos_store hdec3.valid ⟨hstorePos⟩
  have hstep04 : DecoderStep decId state s4 := hstep03.trans hstep34
  have hnid4 : allocI < s4.nextId := Nat.lt_of_lt_of_le hallocI_lt hstep34.nextId
  have hload3_4 : load s4 (.pointer (.pointer false false (.pointer true false decoderType)) ⟨state.nextId, 0⟩) =
      .ok (decoderPtr decId) :=
    load_of_lookup_eq hdec3.valid hdec4.valid
      (hstep34.other state.nextId (by omega) (Nat.lt_of_lt_of_le hallocI_gt (Nat.le_of_lt hallocI_lt))) hload3
  have hload10_4 : load s4 (.pointer (.pointer true false usize) ⟨allocI, 0⟩) = .ok (sizeVal i) :=
    load_of_lookup_eq hdec3.valid hdec4.valid
      (hstep34.other allocI (by omega) hallocI_lt) hload10
  have hroot10_4 : RootWritable s4 usize allocI :=
    rootWritable_of_decoderStep hroot10 hstep34 (by omega) hallocI_lt
  apply step_bind_memory (v := .scalar .unit) (s' := s4)
  · subst hv44
    exact eval_store (by simp [Control.Env.set]) (by simp) rfl (uint_valid hsum_lt) hstorePos
  · rfl
  generalize hv47 : sizeVal i = v47
  apply step_bind_memory (v := v47) (s' := s4)
  · subst hv47; exact eval_load (by simp [Control.Env.set, hget10]) rfl hload10_4
  · subst hv47; exact uint_hasType hi_lt64
  generalize hp48 : (MemoryAir.Prim.scalar (.arithmetic .add .unchecked (.local 47) (.constant (.int false 64 1)))) = p48
  generalize hv48 : sizeVal (i + 1) = v48
  apply step_bind_memory (v := v48) (s' := s4)
  · subst hv48; subst hp48; subst hv47
    exact eval_scalar_add_unchecked_const (w := 64) (by simp [Control.Env.set, sizeVal]) hi_lt64 (by decide) hi1_lt64
  · subst hv48; exact uint_hasType hi1_lt64
  obtain ⟨s5, hstoreI⟩ := u64_store_ok hdec4.valid hroot10_4 hi1_lt64
  have hload10_5 : load s5 (.pointer (.pointer true false usize) ⟨allocI, 0⟩) = .ok (sizeVal (i + 1)) :=
    load_after_store s4 _ _ s5 hstoreI
  have ⟨hval5, hnid45, hother45⟩ := store_other_lookup hdec4.valid hstoreI
  have hdec5 : DecoderState s5 decId view bytes (p2 + size) :=
    store_u64_preserves_decoder hdec4 (by omega) (by omega) hstoreI
  have hstep05 : DecoderStep decId state s5 :=
    ⟨hval5, by rw [hnid45]; exact hstep04.nextId, fun id hne hlt =>
      (hother45 id (show id ≠ allocI by omega)).trans (hstep04.other id hne hlt)⟩
  have hload3_5 : load s5 (.pointer (.pointer false false (.pointer true false decoderType)) ⟨state.nextId, 0⟩) =
      .ok (decoderPtr decId) :=
    load_of_lookup_eq hdec4.valid hval5 (hother45 state.nextId (show state.nextId ≠ allocI by omega)) hload3_4
  have hroot10_5 : RootWritable s5 usize allocI :=
    store_preserves_rootWritable hroot10_4 hstoreI
  apply step_bind_memory (v := .scalar .unit) (s' := s5)
  · subst hv48
    exact eval_store (by simp [Control.Env.set, hget10]) (by simp) rfl (uint_valid hi1_lt64) hstoreI
  · rfl
  apply step_jump (v := .scalar .unit)
  · rfl
  · exact hjump s5 _ hdec5 hstep05 (by rw [hnid45]; exact hnid4)
      (by simp [Control.Env.set, hget3]) (by simp [Control.Env.set, hget9]) (by simp [Control.Env.set, hget10])
      hload3_5 hload10_5 hroot10_5

private theorem tagBuffer_after_size {ctx : VC.Context} {env : MemoryAir.Env}
    {post : VC.Post} {errors : FaultCondition}
    {state s2 : State} {decId allocI count i p2 size : Nat}
    {view : ByteArray.View} {bytes : Nat → BitVec 8}
    (hprog : ctx.program = Generated.functions)
    (hpol : ctx.resources = .history)
    (hdec2 : DecoderState s2 decId view bytes p2)
    (hstep02 : DecoderStep decId state s2)
    (hcount_lt : count < 2 ^ 64)
    (hi_lt : i < count)
    (hallocI_gt : state.nextId < allocI)
    (hallocI_lt : allocI < s2.nextId)
    (hdecOlder : decId < state.nextId)
    (hviewOlder : view.address.allocation < state.nextId)
    (hsize_lt : size < 2 ^ 64)
    (hload3 : load s2 (.pointer (.pointer false false (.pointer true false decoderType)) ⟨state.nextId, 0⟩) =
      .ok (decoderPtr decId))
    (hload10 : load s2 (.pointer (.pointer true false usize) ⟨allocI, 0⟩) = .ok (sizeVal i))
    (hroot10 : RootWritable s2 usize allocI)
    (hget3 : env 3 = some (.pointer (.pointer false false (.pointer true false decoderType)) ⟨state.nextId, 0⟩))
    (hget9 : env 9 = some (sizeVal count))
    (hget10 : env 10 = some (.pointer (.pointer true false usize) ⟨allocI, 0⟩))
    (hget29 : env 29 = some (sizeVal size))
    (hretTrunc : ¬(p2 ≤ view.length ∧ size ≤ view.length - p2) →
      ∀ s3, DecoderState s3 decId view bytes p2 → DecoderStep decId state s3 →
        post (.returned errTruncated) s3)
    (hjump : p2 ≤ view.length → size ≤ view.length - p2 →
      ∀ s5 env',
        DecoderState s5 decId view bytes (p2 + size) →
        DecoderStep decId state s5 →
        allocI < s5.nextId →
        env' 3 = some (.pointer (.pointer false false (.pointer true false decoderType)) ⟨state.nextId, 0⟩) →
        env' 9 = some (sizeVal count) →
        env' 10 = some (.pointer (.pointer true false usize) ⟨allocI, 0⟩) →
        load s5 (.pointer (.pointer false false (.pointer true false decoderType)) ⟨state.nextId, 0⟩) =
          .ok (decoderPtr decId) →
        load s5 (.pointer (.pointer true false usize) ⟨allocI, 0⟩) = .ok (sizeVal (i + 1)) →
        RootWritable s5 usize allocI →
        post (.jumped 14 (.scalar .unit) env') s5)
    (hfault : ∀ s', errors .outOfMemory s') :
    wp (VC.Action.code ctx
      (.bind 33 (.pointer true false decoderType) (.memory (.load (.local 3))) <|
       .bind 34 usize (.memory (.scalar (.cast .unchecked (.int false 64) (.local 29)))) <|
       .bind 35 (.errorValue .result protoErrors) (.call Generated.FunctionId.fn_need [(.local 33), (.local 34)]) <|
       .bind 149 (.scalar .bool) (.memory (.testError false (.local 35))) <|
       .branch (.local 149)
         (.bind 36 (.errorValue .tag protoErrors) (.memory (.unwrapError false (.local 35))) <|
          .bind 37 (.errorValue .result protoErrors) (.memory (.wrapError protoErrors (.local 36))) <|
          (.ret (.local 37)))
         (.bind 39 (.scalar .unit) (.memory (.unwrapError true (.local 35))) <|
          .bind 40 (.pointer true false decoderType) (.memory (.load (.local 3))) <|
          .bind 41 (.pointer true false usize) (.memory (.fieldPointer (.local 40) 16)) <|
          .bind 42 usize (.memory (.load (.local 41))) <|
          .bind 43 usize (.memory (.scalar (.cast .unchecked (.int false 64) (.local 29)))) <|
          .bind 44 usize (.memory (.scalar (.arithmetic .add .unchecked (.local 42) (.local 43)))) <|
          .bind 45 (.scalar .unit) (.memory (.store (.local 41) (.local 44))) <|
          .bind 47 usize (.memory (.load (.local 10))) <|
          .bind 48 usize (.memory (.scalar (.arithmetic .add .unchecked (.local 47) (.constant (.int false 64 1))))) <|
          .bind 49 (.scalar .unit) (.memory (.store (.local 10) (.local 48))) <|
          (.jump 14 (.constant (.scalar .unit))))) env)
      post errors s2 := by
  have hsize_lim : size < addressLimit := hsize_lt
  apply step_bind_memory (v := decoderPtr decId) (s' := s2)
  · exact eval_load (by simp [hget3]) rfl hload3
  · rfl
  generalize hp34 : (MemoryAir.Prim.scalar (.cast .unchecked (.int false 64) (.local 29))) = p34
  generalize hv34 : sizeVal size = v34
  apply step_bind_memory (v := v34) (s' := s2)
  · subst hv34; subst hp34
    exact eval_scalar_cast_unchecked (w1 := 64) (w2 := 64)
      (by simp [Control.Env.set, hget29, sizeVal]) hsize_lt hsize_lt
  · subst hv34; exact uint_hasType hsize_lt
  apply generalize_code_env
  intro env34 henv34
  have hget3_34 : env34 3 = some (.pointer (.pointer false false (.pointer true false decoderType)) ⟨state.nextId, 0⟩) := by
    subst henv34; simp [Control.Env.set, hget3]
  have hget9_34 : env34 9 = some (sizeVal count) := by
    subst henv34; simp [Control.Env.set, hget9]
  have hget10_34 : env34 10 = some (.pointer (.pointer true false usize) ⟨allocI, 0⟩) := by
    subst henv34; simp [Control.Env.set, hget10]
  have hget29_34 : env34 29 = some (sizeVal size) := by
    subst henv34; simp [Control.Env.set, hget29]
  have hget33_34 : env34 33 = some (decoderPtr decId) := by
    subst henv34; simp [Control.Env.set]
  have hget34_34 : env34 34 = some (sizeVal size) := by
    subst henv34; subst hv34; simp [Control.Env.set]
  apply (VC.bind_spec ctx 35 (.errorValue .result protoErrors)
    (.call Generated.FunctionId.fn_need [(.local 33), (.local 34)]) _ env34 post errors).le_wp s2
  rw [VC.wp_effect]
  have hargs : [MemoryAir.Ref.local 33, MemoryAir.Ref.local 34].mapM (fun ref => ref.eval env34) =
      .ok [decoderPtr decId, sizeVal size] := by
    have hv33 : MemoryAir.Ref.eval (.local 33) env34 = .ok (decoderPtr decId) := ref_eval_local hget33_34 rfl
    have hv34' : MemoryAir.Ref.eval (.local 34) env34 = .ok (sizeVal size) :=
      ref_eval_local hget34_34 (uint_valid hsize_lt)
    simp only [List.mapM_cons, List.mapM_nil, hv33, hv34', bind, Except.bind, pure, Except.pure]
  simp only [VC.effect, hargs, meet_prop_eq_and, himp_prop_eq_imp, ofProp_prop_eq]
  rw [hprog, hpol]
  have hneedWp := (need_checked s2 decId view bytes p2 size hdec2 hsize_lim).le_wp s2 rfl
  refine invoke_wp_mono hneedWp ?_ ?_
  · intro res s3 hneed
    obtain ⟨hres, hval3, hnid23, hheap23⟩ := hneed
    have hdec3 : DecoderState s3 decId view bytes p2 := hdec2.of_heap_eq hval3 hheap23
    have hstep23 : DecoderStep decId s2 s3 := ⟨hval3, hnid23, fun id _ _ => by rw [hheap23]⟩
    have hstep03 : DecoderStep decId state s3 := hstep02.trans hstep23
    have hload3_3 : load s3 (.pointer (.pointer false false (.pointer true false decoderType)) ⟨state.nextId, 0⟩) =
        .ok (decoderPtr decId) :=
      load_of_lookup_eq hdec2.valid hval3 (by rw [hheap23]) hload3
    have hload10_3 : load s3 (.pointer (.pointer true false usize) ⟨allocI, 0⟩) = .ok (sizeVal i) :=
      load_of_lookup_eq hdec2.valid hval3 (by rw [hheap23]) hload10
    have hroot10_3 : RootWritable s3 usize allocI :=
      rootWritable_of_decoderStep hroot10 hstep23 (by omega) hallocI_lt
    constructor
    · intro _
      by_cases hok : p2 ≤ view.length ∧ size ≤ view.length - p2
      · simp only [hok] at hres
        subst hres
        apply step_bind_memory (v := .scalar (.bool false)) (s' := s3)
        · exact eval_testError_result_ok (errs := protoErrors) (by simp [Control.Env.set, okUnit])
        · decide
        apply step_branch_false
        · exact ref_eval_local (by simp [Control.Env.set]) (by decide)
        apply generalize_code_env
        intro env149 henv149
        have hget3_149 : env149 3 = some (.pointer (.pointer false false (.pointer true false decoderType)) ⟨state.nextId, 0⟩) := by
          subst henv149; simp [Control.Env.set, hget3_34]
        have hget9_149 : env149 9 = some (sizeVal count) := by
          subst henv149; simp [Control.Env.set, hget9_34]
        have hget10_149 : env149 10 = some (.pointer (.pointer true false usize) ⟨allocI, 0⟩) := by
          subst henv149; simp [Control.Env.set, hget10_34]
        have hget29_149 : env149 29 = some (sizeVal size) := by
          subst henv149; simp [Control.Env.set, hget29_34]
        have hget35_149 : env149 35 = some okUnit := by
          subst henv149; simp [Control.Env.set]
        subst hp34
        exact tagBuffer_after_need hdec3 hstep03 hcount_lt hi_lt hallocI_gt
          (Nat.lt_of_lt_of_le hallocI_lt hnid23) hdecOlder hviewOlder hok.1 hok.2 hsize_lt
          hload3_3 hload10_3 hroot10_3 hget3_149 hget9_149 hget10_149 hget29_149 hget35_149
          (hjump hok.1 hok.2)
      · simp only [hok, ↓reduceIte] at hres
        subst hres
        apply step_bind_memory (v := .scalar (.bool true)) (s' := s3)
        · exact eval_testError_result_err (nonError := false) (errs := protoErrors) (name := "Truncated")
            (by simp [Control.Env.set, errTruncated]) (by decide)
        · decide
        apply step_branch_true
        · exact ref_eval_local (by simp [Control.Env.set]) (by decide)
        apply step_bind_memory (v := .errorValue .tag protoErrors (some "Truncated")) (s' := s3)
        · exact eval_unwrapError_result_err (errs := protoErrors) (name := "Truncated")
            (by simp [Control.Env.set, errTruncated]) (by decide)
        · decide
        apply step_bind_memory (v := errTruncated) (s' := s3)
        · exact eval_wrapError_result (errs := protoErrors) (name := "Truncated")
            (by simp [Control.Env.set]) (by decide)
        · decide
        apply step_ret (v := errTruncated)
        · exact ref_eval_local (by simp [Control.Env.set]) (by decide)
        · exact hretTrunc hok s3 hdec3 hstep03
    · intro hnotty
      by_cases hok : p2 ≤ view.length ∧ size ≤ view.length - p2
      · simp only [hok] at hres; subst hres; exact False.elim (hnotty (by decide))
      · simp only [hok, ↓reduceIte] at hres; subst hres; exact False.elim (hnotty (by decide))
  · intro fault s3 hflt
    subst hflt
    exact hfault s3

private theorem tagBuffer_after_tag {ctx : VC.Context} {env : MemoryAir.Env}
    {post : VC.Post} {errors : FaultCondition}
    {state s1 : State} {decId allocI count i p1 : Nat}
    {view : ByteArray.View} {bytes : Nat → BitVec 8}
    (hprog : ctx.program = Generated.functions)
    (hpol : ctx.resources = .history)
    (hdec1 : DecoderState s1 decId view bytes p1)
    (hstep01 : DecoderStep decId state s1)
    (hcount_lt : count < 2 ^ 64)
    (hi_lt : i < count)
    (hallocI_gt : state.nextId < allocI)
    (hallocI_lt : allocI < s1.nextId)
    (hdecOlder : decId < state.nextId)
    (hviewOlder : view.address.allocation < state.nextId)
    (hload3 : load s1 (.pointer (.pointer false false (.pointer true false decoderType)) ⟨state.nextId, 0⟩) =
      .ok (decoderPtr decId))
    (hload10 : load s1 (.pointer (.pointer true false usize) ⟨allocI, 0⟩) = .ok (sizeVal i))
    (hroot10 : RootWritable s1 usize allocI)
    (hget3 : env 3 = some (.pointer (.pointer false false (.pointer true false decoderType)) ⟨state.nextId, 0⟩))
    (hget9 : env 9 = some (sizeVal count))
    (hget10 : env 10 = some (.pointer (.pointer true false usize) ⟨allocI, 0⟩))
    (hretTrunc : ∀ p2, (uvarintSpec bytes view.length p1 = .truncated p2 ∨
        ∃ size, uvarintSpec bytes view.length p1 = .ok size p2 ∧ ¬(p2 ≤ view.length ∧ size ≤ view.length - p2)) →
      ∀ s', DecoderState s' decId view bytes p2 → DecoderStep decId state s' →
        post (.returned errTruncated) s')
    (hretOver : ∀ p2, uvarintSpec bytes view.length p1 = .overflow p2 →
      ∀ s', DecoderState s' decId view bytes p2 → DecoderStep decId state s' →
        post (.returned errOverflow) s')
    (hjump : ∀ size p2, uvarintSpec bytes view.length p1 = .ok size p2 →
      p2 ≤ view.length → size ≤ view.length - p2 →
      ∀ s5 env',
        DecoderState s5 decId view bytes (p2 + size) →
        DecoderStep decId state s5 →
        allocI < s5.nextId →
        env' 3 = some (.pointer (.pointer false false (.pointer true false decoderType)) ⟨state.nextId, 0⟩) →
        env' 9 = some (sizeVal count) →
        env' 10 = some (.pointer (.pointer true false usize) ⟨allocI, 0⟩) →
        load s5 (.pointer (.pointer false false (.pointer true false decoderType)) ⟨state.nextId, 0⟩) =
          .ok (decoderPtr decId) →
        load s5 (.pointer (.pointer true false usize) ⟨allocI, 0⟩) = .ok (sizeVal (i + 1)) →
        RootWritable s5 usize allocI →
        post (.jumped 14 (.scalar .unit) env') s5)
    (hfault : ∀ s', errors .outOfMemory s') :
    wp (VC.Action.code ctx
      (.bind 24 (.pointer true false decoderType) (.memory (.load (.local 3))) <|
       .bind 25 (.errorScalar (.int false 64) protoErrors) (.call Generated.FunctionId.fn_uvarint [(.local 24)]) <|
       .bind 139 (.scalar .bool) (.memory (.testError false (.local 25))) <|
       .branch (.local 139)
         (.bind 26 (.errorValue .tag protoErrors) (.memory (.unwrapError false (.local 25))) <|
          .bind 27 (.errorValue .result protoErrors) (.memory (.wrapError protoErrors (.local 26))) <|
          (.ret (.local 27)))
         (.bind 29 usize (.memory (.unwrapError true (.local 25))) <|
          .bind 33 (.pointer true false decoderType) (.memory (.load (.local 3))) <|
          .bind 34 usize (.memory (.scalar (.cast .unchecked (.int false 64) (.local 29)))) <|
          .bind 35 (.errorValue .result protoErrors) (.call Generated.FunctionId.fn_need [(.local 33), (.local 34)]) <|
          .bind 149 (.scalar .bool) (.memory (.testError false (.local 35))) <|
          .branch (.local 149)
            (.bind 36 (.errorValue .tag protoErrors) (.memory (.unwrapError false (.local 35))) <|
             .bind 37 (.errorValue .result protoErrors) (.memory (.wrapError protoErrors (.local 36))) <|
             (.ret (.local 37)))
            (.bind 39 (.scalar .unit) (.memory (.unwrapError true (.local 35))) <|
             .bind 40 (.pointer true false decoderType) (.memory (.load (.local 3))) <|
             .bind 41 (.pointer true false usize) (.memory (.fieldPointer (.local 40) 16)) <|
             .bind 42 usize (.memory (.load (.local 41))) <|
             .bind 43 usize (.memory (.scalar (.cast .unchecked (.int false 64) (.local 29)))) <|
             .bind 44 usize (.memory (.scalar (.arithmetic .add .unchecked (.local 42) (.local 43)))) <|
             .bind 45 (.scalar .unit) (.memory (.store (.local 41) (.local 44))) <|
             .bind 47 usize (.memory (.load (.local 10))) <|
             .bind 48 usize (.memory (.scalar (.arithmetic .add .unchecked (.local 47) (.constant (.int false 64 1))))) <|
             .bind 49 (.scalar .unit) (.memory (.store (.local 10) (.local 48))) <|
             (.jump 14 (.constant (.scalar .unit)))))) env)
      post errors s1 := by
  apply step_bind_memory (v := decoderPtr decId) (s' := s1)
  · exact eval_load (by simp [hget3]) rfl hload3
  · rfl
  apply generalize_code_env
  intro env24 henv24
  have hget3_24 : env24 3 = some (.pointer (.pointer false false (.pointer true false decoderType)) ⟨state.nextId, 0⟩) := by
    subst henv24; simp [Control.Env.set, hget3]
  have hget9_24 : env24 9 = some (sizeVal count) := by
    subst henv24; simp [Control.Env.set, hget9]
  have hget10_24 : env24 10 = some (.pointer (.pointer true false usize) ⟨allocI, 0⟩) := by
    subst henv24; simp [Control.Env.set, hget10]
  have hget24_24 : env24 24 = some (decoderPtr decId) := by
    subst henv24; simp [Control.Env.set]
  apply (VC.bind_spec ctx 25 (.errorScalar (.int false 64) protoErrors)
    (.call Generated.FunctionId.fn_uvarint [(.local 24)]) _ env24 post errors).le_wp s1
  rw [VC.wp_effect]
  have hargs : [MemoryAir.Ref.local 24].mapM (fun ref => ref.eval env24) = .ok [decoderPtr decId] := by
    have hv24 : MemoryAir.Ref.eval (.local 24) env24 = .ok (decoderPtr decId) := ref_eval_local hget24_24 rfl
    simp only [List.mapM_cons, List.mapM_nil, hv24, bind, Except.bind, pure, Except.pure]
  simp only [VC.effect, hargs, meet_prop_eq_and, himp_prop_eq_imp, ofProp_prop_eq]
  rw [hprog, hpol]
  have huvWp := (uvarint_checked s1 decId view bytes p1 hdec1).le_wp s1 rfl
  refine invoke_wp_mono huvWp ?_ ?_
  · intro res s2 huv
    obtain ⟨hres, hstep12⟩ := huv
    have hstep02 : DecoderStep decId state s2 := hstep01.trans hstep12
    have hallocI_lt2 : allocI < s2.nextId := Nat.lt_of_lt_of_le hallocI_lt hstep12.nextId
    have hload3_2 : load s2 (.pointer (.pointer false false (.pointer true false decoderType)) ⟨state.nextId, 0⟩) =
        .ok (decoderPtr decId) :=
      load_of_lookup_eq hdec1.valid hstep12.valid
        (hstep12.other state.nextId (by omega) (Nat.lt_of_lt_of_le hallocI_gt (Nat.le_of_lt hallocI_lt))) hload3
    have hload10_2 : load s2 (.pointer (.pointer true false usize) ⟨allocI, 0⟩) = .ok (sizeVal i) :=
      load_of_lookup_eq hdec1.valid hstep12.valid
        (hstep12.other allocI (by omega) hallocI_lt) hload10
    have hroot10_2 : RootWritable s2 usize allocI :=
      rootWritable_of_decoderStep hroot10 hstep12 (by omega) hallocI_lt
    constructor
    · intro _
      apply generalize_code_env
      intro env25 henv25
      have hget3_25 : env25 3 = some (.pointer (.pointer false false (.pointer true false decoderType)) ⟨state.nextId, 0⟩) := by
        subst henv25; simp [Control.Env.set, hget3_24]
      have hget9_25 : env25 9 = some (sizeVal count) := by
        subst henv25; simp [Control.Env.set, hget9_24]
      have hget10_25 : env25 10 = some (.pointer (.pointer true false usize) ⟨allocI, 0⟩) := by
        subst henv25; simp [Control.Env.set, hget10_24]
      have hget25_25 : env25 25 = some res := by subst henv25; simp [Control.Env.set]
      cases hspec : uvarintSpec bytes view.length p1 with
      | ok size p2 =>
        simp only [hspec] at hres
        rcases hres with ⟨rfl, hdec2⟩
        have hb := uvarintSpec_bounds bytes view.length p1
        simp only [hspec] at hb
        have hsize_lt : size < 2 ^ 64 := hb.1
        apply step_bind_memory (v := .scalar (.bool false)) (s' := s2)
        · exact eval_testError_ok (nonError := false) (sty := .int false 64) (errs := protoErrors)
            (sv := .int false 64 size) (by simpa [okU64] using hget25_25) rfl (uint_scalar_valid hsize_lt)
        · decide
        apply step_branch_false
        · exact ref_eval_local (by simp [Control.Env.set]) (by decide)
        generalize hv29 : sizeVal size = v29
        apply step_bind_memory (v := v29) (s' := s2)
        · subst hv29
          exact eval_unwrapError_ok (sty := .int false 64) (errs := protoErrors) (sv := .int false 64 size)
            (by simp [Control.Env.set, hget25_25, okU64]) rfl (uint_scalar_valid hsize_lt)
        · subst hv29; exact uint_hasType hsize_lt
        apply generalize_code_env
        intro env29 henv29
        have hget3_29 : env29 3 = some (.pointer (.pointer false false (.pointer true false decoderType)) ⟨state.nextId, 0⟩) := by
          subst henv29; simp [Control.Env.set, hget3_25]
        have hget9_29 : env29 9 = some (sizeVal count) := by
          subst henv29; simp [Control.Env.set, hget9_25]
        have hget10_29 : env29 10 = some (.pointer (.pointer true false usize) ⟨allocI, 0⟩) := by
          subst henv29; simp [Control.Env.set, hget10_25]
        have hget29_29 : env29 29 = some (sizeVal size) := by
          subst henv29; subst hv29; simp [Control.Env.set]
        exact tagBuffer_after_size hprog hpol hdec2 hstep02 hcount_lt hi_lt hallocI_gt hallocI_lt2
          hdecOlder hviewOlder hsize_lt hload3_2 hload10_2 hroot10_2
          hget3_29 hget9_29 hget10_29 hget29_29
          (fun hnot s3 hdec3 hstep03 => hretTrunc p2 (Or.inr ⟨size, hspec, hnot⟩) s3 hdec3 hstep03)
          (hjump size p2 hspec)
          hfault
      | truncated p2 =>
        simp only [hspec] at hres
        rcases hres with ⟨rfl, hdec2⟩
        apply step_bind_memory (v := .scalar (.bool true)) (s' := s2)
        · exact eval_testError_scalar_err (nonError := false) (sty := .int false 64) (errs := protoErrors)
            (name := "Truncated") (by simpa [errU64Truncated] using hget25_25) (by decide)
        · decide
        apply step_branch_true
        · exact ref_eval_local (by simp [Control.Env.set]) (by decide)
        apply step_bind_memory (v := .errorValue .tag protoErrors (some "Truncated")) (s' := s2)
        · exact eval_unwrapError_scalar_err (sty := .int false 64) (errs := protoErrors)
            (name := "Truncated") (by simp [Control.Env.set, hget25_25, errU64Truncated]) (by decide)
        · decide
        apply step_bind_memory (v := errTruncated) (s' := s2)
        · exact eval_wrapError_result (errs := protoErrors) (name := "Truncated")
            (by simp [Control.Env.set]) (by decide)
        · decide
        apply step_ret (v := errTruncated)
        · exact ref_eval_local (by simp [Control.Env.set]) (by decide)
        · exact hretTrunc p2 (Or.inl hspec) s2 hdec2 hstep02
      | overflow p2 =>
        simp only [hspec] at hres
        rcases hres with ⟨rfl, hdec2⟩
        apply step_bind_memory (v := .scalar (.bool true)) (s' := s2)
        · exact eval_testError_scalar_err (nonError := false) (sty := .int false 64) (errs := protoErrors)
            (name := "Overflow") (by simpa [errU64Overflow] using hget25_25) (by decide)
        · decide
        apply step_branch_true
        · exact ref_eval_local (by simp [Control.Env.set]) (by decide)
        apply step_bind_memory (v := .errorValue .tag protoErrors (some "Overflow")) (s' := s2)
        · exact eval_unwrapError_scalar_err (sty := .int false 64) (errs := protoErrors)
            (name := "Overflow") (by simp [Control.Env.set, hget25_25, errU64Overflow]) (by decide)
        · decide
        apply step_bind_memory (v := errOverflow) (s' := s2)
        · exact eval_wrapError_result (errs := protoErrors) (name := "Overflow")
            (by simp [Control.Env.set]) (by decide)
        · decide
        apply step_ret (v := errOverflow)
        · exact ref_eval_local (by simp [Control.Env.set]) (by decide)
        · exact hretOver p2 hspec s2 hdec2 hstep02
    · intro hnotty
      cases hspec : uvarintSpec bytes view.length p1 with
      | ok val _ =>
        simp only [hspec] at hres; rcases hres with ⟨rfl, _⟩
        have hb := uvarintSpec_bounds bytes view.length p1; simp only [hspec] at hb
        exact False.elim (hnotty (okU64_hasType_nat hb.1))
      | truncated _ =>
        simp only [hspec] at hres; rcases hres with ⟨rfl, _⟩
        exact False.elim (hnotty (by decide))
      | overflow _ =>
        simp only [hspec] at hres; rcases hres with ⟨rfl, _⟩
        exact False.elim (hnotty (by decide))
  · intro fault s2 hflt
    subst hflt
    exact hfault s2

private theorem tagBuffer_loop_iter {ctx : VC.Context} {env : MemoryAir.Env}
    {post : VC.Post} {errors : FaultCondition}
    {state cur : State} {decId : Nat}
    {view : ByteArray.View} {bytes : Nat → BitVec 8} {pos : Nat}
    (hprog : ctx.program = Generated.functions)
    (hpol : ctx.resources = .history)
    (hdecOlder : decId < state.nextId)
    (hviewOlder : view.address.allocation < state.nextId)
    (hinv : tagBufferInv state decId view bytes pos env cur)
    (hretOk : ∀ endPos s' env', tagBufferSpec bytes view.length pos = .ok endPos →
      DecoderState s' decId view bytes endPos → DecoderStep decId state s' →
      post (.jumped 12 (.scalar .unit) env') s')
    (hretTrunc : ∀ endPos s', tagBufferSpec bytes view.length pos = .truncated endPos →
      DecoderState s' decId view bytes endPos → DecoderStep decId state s' →
      post (.returned errTruncated) s')
    (hretOver : ∀ endPos s', tagBufferSpec bytes view.length pos = .overflow endPos →
      DecoderState s' decId view bytes endPos → DecoderStep decId state s' →
      post (.returned errOverflow) s')
    (hrepeat : ∀ env' s', tagBufferInv state decId view bytes pos env' s' →
      wp (VC.Action.code ctx (.repeat rfl 13) env') post errors s')
    (hfault : ∀ s', errors .outOfMemory s') :
    wp (VC.Action.code ctx
      (.block 14 (.scalar .unit) (
        .bind 15 usize (.memory (.load (.local 10))) <|
        .bind 16 (.scalar .bool) (.memory (.scalar (.comparison .lt (.local 15) (.local 9)))) <|
        .branch (.local 16)
          (.bind 18 (.pointer true false decoderType) (.memory (.load (.local 3))) <|
           .bind 19 (.errorScalar (.int false 64) protoErrors) (.call Generated.FunctionId.fn_uvarint [(.local 18)]) <|
           .bind 133 (.scalar .bool) (.memory (.testError false (.local 19))) <|
           .branch (.local 133)
             (.bind 20 (.errorValue .tag protoErrors) (.memory (.unwrapError false (.local 19))) <|
              .bind 21 (.errorValue .result protoErrors) (.memory (.wrapError protoErrors (.local 20))) <|
              (.ret (.local 21)))
             (.bind 23 usize (.memory (.unwrapError true (.local 19))) <|
              .bind 24 (.pointer true false decoderType) (.memory (.load (.local 3))) <|
              .bind 25 (.errorScalar (.int false 64) protoErrors) (.call Generated.FunctionId.fn_uvarint [(.local 24)]) <|
              .bind 139 (.scalar .bool) (.memory (.testError false (.local 25))) <|
              .branch (.local 139)
                (.bind 26 (.errorValue .tag protoErrors) (.memory (.unwrapError false (.local 25))) <|
                 .bind 27 (.errorValue .result protoErrors) (.memory (.wrapError protoErrors (.local 26))) <|
                 (.ret (.local 27)))
                (.bind 29 usize (.memory (.unwrapError true (.local 25))) <|
                 .bind 33 (.pointer true false decoderType) (.memory (.load (.local 3))) <|
                 .bind 34 usize (.memory (.scalar (.cast .unchecked (.int false 64) (.local 29)))) <|
                 .bind 35 (.errorValue .result protoErrors) (.call Generated.FunctionId.fn_need [(.local 33), (.local 34)]) <|
                 .bind 149 (.scalar .bool) (.memory (.testError false (.local 35))) <|
                 .branch (.local 149)
                   (.bind 36 (.errorValue .tag protoErrors) (.memory (.unwrapError false (.local 35))) <|
                    .bind 37 (.errorValue .result protoErrors) (.memory (.wrapError protoErrors (.local 36))) <|
                    (.ret (.local 37)))
                   (.bind 39 (.scalar .unit) (.memory (.unwrapError true (.local 35))) <|
                    .bind 40 (.pointer true false decoderType) (.memory (.load (.local 3))) <|
                    .bind 41 (.pointer true false usize) (.memory (.fieldPointer (.local 40) 16)) <|
                    .bind 42 usize (.memory (.load (.local 41))) <|
                    .bind 43 usize (.memory (.scalar (.cast .unchecked (.int false 64) (.local 29)))) <|
                    .bind 44 usize (.memory (.scalar (.arithmetic .add .unchecked (.local 42) (.local 43)))) <|
                    .bind 45 (.scalar .unit) (.memory (.store (.local 41) (.local 44))) <|
                    .bind 47 usize (.memory (.load (.local 10))) <|
                    .bind 48 usize (.memory (.scalar (.arithmetic .add .unchecked (.local 47) (.constant (.int false 64 1))))) <|
                    .bind 49 (.scalar .unit) (.memory (.store (.local 10) (.local 48))) <|
                    (.jump 14 (.constant (.scalar .unit)))))))
          (.jump 12 (.constant (.scalar .unit)))) <|
       (.repeat rfl 13)) env)
      post errors cur := by
  obtain ⟨count, i, curPos, allocI, hcount_lt, hi_le, hallocI_gt, hallocI_lt,
    hspec_eq, hdecCur, hstepCur, hget3, hget9, hget10, hload3, hload10, hroot10⟩ := hinv
  have hi_lt64 : i < 2 ^ 64 := by omega
  apply step_block
  generalize hv15 : sizeVal i = v15
  apply step_bind_memory (v := v15) (s' := cur)
  · subst hv15; exact eval_load (by simp [hget10]) rfl hload10
  · subst hv15; exact uint_hasType hi_lt64
  generalize hp16 : (MemoryAir.Prim.scalar (.comparison .lt (.local 15) (.local 9))) = p16
  by_cases hilt : i < count
  · have hrem : count - i = (count - (i + 1)) + 1 := by omega
    apply step_bind_memory (v := .scalar (.bool true)) (s' := cur)
    · subst hp16; subst hv15
      have hcmp := eval_scalar_cmp_lt_u64 (i1 := 15) (i2 := 9) (a := i) (b := count)
        (args := ctx.arguments) (env := env.set 15 (sizeVal i)) (s := cur)
        (by simp [Control.Env.set]) (by simp [Control.Env.set, hget9]) hi_lt64 hcount_lt
      simpa [hilt] using hcmp
    · decide
    apply step_branch_true
    · exact ref_eval_local (by simp [Control.Env.set]) (by decide)
    apply step_bind_memory (v := decoderPtr decId) (s' := cur)
    · exact eval_load (by simp [Control.Env.set, hget3]) rfl hload3
    · rfl
    apply generalize_code_env
    intro env18 henv18
    have hget3_18 : env18 3 = some (.pointer (.pointer false false (.pointer true false decoderType)) ⟨state.nextId, 0⟩) := by
      subst henv18; simp [Control.Env.set, hget3]
    have hget9_18 : env18 9 = some (sizeVal count) := by
      subst henv18; simp [Control.Env.set, hget9]
    have hget10_18 : env18 10 = some (.pointer (.pointer true false usize) ⟨allocI, 0⟩) := by
      subst henv18; simp [Control.Env.set, hget10]
    have hget18_18 : env18 18 = some (decoderPtr decId) := by
      subst henv18; simp [Control.Env.set]
    apply (VC.bind_spec ctx 19 (.errorScalar (.int false 64) protoErrors)
      (.call Generated.FunctionId.fn_uvarint [(.local 18)]) _ env18 _ _).le_wp cur
    rw [VC.wp_effect]
    have hargs : [MemoryAir.Ref.local 18].mapM (fun ref => ref.eval env18) = .ok [decoderPtr decId] := by
      have hv18 : MemoryAir.Ref.eval (.local 18) env18 = .ok (decoderPtr decId) := ref_eval_local hget18_18 rfl
      simp only [List.mapM_cons, List.mapM_nil, hv18, bind, Except.bind, pure, Except.pure]
    simp only [VC.effect, hargs, meet_prop_eq_and, himp_prop_eq_imp, ofProp_prop_eq]
    rw [hprog, hpol]
    have huvWp := (uvarint_checked cur decId view bytes curPos hdecCur).le_wp cur rfl
    refine invoke_wp_mono huvWp ?_ ?_
    · intro res s1 huv
      obtain ⟨hres, hstep01'⟩ := huv
      have hstep01 : DecoderStep decId state s1 := hstepCur.trans hstep01'
      have hallocI_lt1 : allocI < s1.nextId := Nat.lt_of_lt_of_le hallocI_lt hstep01'.nextId
      have hload3_1 : load s1 (.pointer (.pointer false false (.pointer true false decoderType)) ⟨state.nextId, 0⟩) =
          .ok (decoderPtr decId) :=
        load_of_lookup_eq hdecCur.valid hstep01'.valid
          (hstep01'.other state.nextId (by omega) (Nat.lt_of_lt_of_le hallocI_gt (Nat.le_of_lt hallocI_lt))) hload3
      have hload10_1 : load s1 (.pointer (.pointer true false usize) ⟨allocI, 0⟩) = .ok (sizeVal i) :=
        load_of_lookup_eq hdecCur.valid hstep01'.valid
          (hstep01'.other allocI (by omega) hallocI_lt) hload10
      have hroot10_1 : RootWritable s1 usize allocI :=
        rootWritable_of_decoderStep hroot10 hstep01' (by omega) hallocI_lt
      constructor
      · intro _
        apply generalize_code_env
        intro env19 henv19
        have hget3_19 : env19 3 = some (.pointer (.pointer false false (.pointer true false decoderType)) ⟨state.nextId, 0⟩) := by
          subst henv19; simp [Control.Env.set, hget3_18]
        have hget9_19 : env19 9 = some (sizeVal count) := by
          subst henv19; simp [Control.Env.set, hget9_18]
        have hget10_19 : env19 10 = some (.pointer (.pointer true false usize) ⟨allocI, 0⟩) := by
          subst henv19; simp [Control.Env.set, hget10_18]
        have hget19_19 : env19 19 = some res := by subst henv19; simp [Control.Env.set]
        cases hspec1 : uvarintSpec bytes view.length curPos with
        | ok tag p1 =>
          simp only [hspec1] at hres
          rcases hres with ⟨rfl, hdec1⟩
          have hb1 := uvarintSpec_bounds bytes view.length curPos
          simp only [hspec1] at hb1
          have htag_lt : tag < 2 ^ 64 := hb1.1
          apply step_bind_memory (v := .scalar (.bool false)) (s' := s1)
          · exact eval_testError_ok (nonError := false) (sty := .int false 64) (errs := protoErrors)
              (sv := .int false 64 tag) (by simpa [okU64] using hget19_19) rfl (uint_scalar_valid htag_lt)
          · decide
          apply step_branch_false
          · exact ref_eval_local (by simp [Control.Env.set]) (by decide)
          generalize hv23 : sizeVal tag = v23
          apply step_bind_memory (v := v23) (s' := s1)
          · subst hv23
            exact eval_unwrapError_ok (sty := .int false 64) (errs := protoErrors) (sv := .int false 64 tag)
              (by simp [Control.Env.set, hget19_19, okU64]) rfl (uint_scalar_valid htag_lt)
          · subst hv23; exact uint_hasType htag_lt
          apply generalize_code_env
          intro env23 henv23
          have hget3_23 : env23 3 = some (.pointer (.pointer false false (.pointer true false decoderType)) ⟨state.nextId, 0⟩) := by
            subst henv23; simp [Control.Env.set, hget3_19]
          have hget9_23 : env23 9 = some (sizeVal count) := by
            subst henv23; simp [Control.Env.set, hget9_19]
          have hget10_23 : env23 10 = some (.pointer (.pointer true false usize) ⟨allocI, 0⟩) := by
            subst henv23; simp [Control.Env.set, hget10_19]
          exact tagBuffer_after_tag hprog hpol hdec1 hstep01 hcount_lt hilt hallocI_gt hallocI_lt1
            hdecOlder hviewOlder hload3_1 hload10_1 hroot10_1 hget3_23 hget9_23 hget10_23
            (fun p2 hcase s' hdec' hstep' => by
              have hsp : tagBufferSpec bytes view.length pos = .truncated p2 := by
                rw [hspec_eq, hrem]; unfold tagBufferLoopSpec
                rcases hcase with htr | ⟨sz, hok2, hnot⟩
                · simp [hspec1, htr]
                · simp [hspec1, hok2, hnot]
              exact finish_return_block (hretTrunc p2 s' hsp hdec' hstep'))
            (fun p2 hov s' hdec' hstep' => by
              have hsp : tagBufferSpec bytes view.length pos = .overflow p2 := by
                rw [hspec_eq, hrem]; unfold tagBufferLoopSpec; simp [hspec1, hov]
              exact finish_return_block (hretOver p2 s' hsp hdec' hstep'))
            (fun sz p2 hok2 hp2_le hsz_le s5 env' hdec5 hstep05 hallocI_lt5 he3 he9 he10 hload3_5 hload10_5 hroot10_5 => by
              have hsp : tagBufferSpec bytes view.length pos =
                  tagBufferLoopSpec bytes view.length (count - (i + 1)) (p2 + sz) := by
                rw [hspec_eq, hrem]
                simp only [tagBufferLoopSpec, hspec1, hok2, hp2_le, hsz_le, and_self, ↓reduceIte]
              apply finish_jump_block (by decide)
              refine hrepeat _ s5 ⟨count, i + 1, p2 + sz, allocI, hcount_lt, by omega, hallocI_gt, hallocI_lt5,
                hsp, hdec5, hstep05, ?_, ?_, ?_, hload3_5, hload10_5, hroot10_5⟩
              · simp [Control.Env.set, he3]
              · simp [Control.Env.set, he9]
              · simp [Control.Env.set, he10])
            hfault
        | truncated p1 =>
          simp only [hspec1] at hres
          rcases hres with ⟨rfl, hdec1⟩
          apply step_bind_memory (v := .scalar (.bool true)) (s' := s1)
          · exact eval_testError_scalar_err (nonError := false) (sty := .int false 64) (errs := protoErrors)
              (name := "Truncated") (by simpa [errU64Truncated] using hget19_19) (by decide)
          · decide
          apply step_branch_true
          · exact ref_eval_local (by simp [Control.Env.set]) (by decide)
          apply step_bind_memory (v := .errorValue .tag protoErrors (some "Truncated")) (s' := s1)
          · exact eval_unwrapError_scalar_err (sty := .int false 64) (errs := protoErrors)
              (name := "Truncated") (by simp [Control.Env.set, hget19_19, errU64Truncated]) (by decide)
          · decide
          apply step_bind_memory (v := errTruncated) (s' := s1)
          · exact eval_wrapError_result (errs := protoErrors) (name := "Truncated")
              (by simp [Control.Env.set]) (by decide)
          · decide
          apply step_ret (v := errTruncated)
          · exact ref_eval_local (by simp [Control.Env.set]) (by decide)
          · have hsp : tagBufferSpec bytes view.length pos = .truncated p1 := by
              rw [hspec_eq, hrem]; unfold tagBufferLoopSpec; simp [hspec1]
            exact finish_return_block (hretTrunc p1 s1 hsp hdec1 hstep01)
        | overflow p1 =>
          simp only [hspec1] at hres
          rcases hres with ⟨rfl, hdec1⟩
          apply step_bind_memory (v := .scalar (.bool true)) (s' := s1)
          · exact eval_testError_scalar_err (nonError := false) (sty := .int false 64) (errs := protoErrors)
              (name := "Overflow") (by simpa [errU64Overflow] using hget19_19) (by decide)
          · decide
          apply step_branch_true
          · exact ref_eval_local (by simp [Control.Env.set]) (by decide)
          apply step_bind_memory (v := .errorValue .tag protoErrors (some "Overflow")) (s' := s1)
          · exact eval_unwrapError_scalar_err (sty := .int false 64) (errs := protoErrors)
              (name := "Overflow") (by simp [Control.Env.set, hget19_19, errU64Overflow]) (by decide)
          · decide
          apply step_bind_memory (v := errOverflow) (s' := s1)
          · exact eval_wrapError_result (errs := protoErrors) (name := "Overflow")
              (by simp [Control.Env.set]) (by decide)
          · decide
          apply step_ret (v := errOverflow)
          · exact ref_eval_local (by simp [Control.Env.set]) (by decide)
          · have hsp : tagBufferSpec bytes view.length pos = .overflow p1 := by
              rw [hspec_eq, hrem]; unfold tagBufferLoopSpec; simp [hspec1]
            exact finish_return_block (hretOver p1 s1 hsp hdec1 hstep01)
      · intro hnotty
        cases hspec1 : uvarintSpec bytes view.length curPos with
        | ok val _ =>
          simp only [hspec1] at hres; rcases hres with ⟨rfl, _⟩
          have hb1 := uvarintSpec_bounds bytes view.length curPos; simp only [hspec1] at hb1
          exact False.elim (hnotty (okU64_hasType_nat hb1.1))
        | truncated _ =>
          simp only [hspec1] at hres; rcases hres with ⟨rfl, _⟩
          exact False.elim (hnotty (by decide))
        | overflow _ =>
          simp only [hspec1] at hres; rcases hres with ⟨rfl, _⟩
          exact False.elim (hnotty (by decide))
    · intro fault s1 hflt
      subst hflt
      exact hfault s1
  · -- i = count: exit loop via jump 12
    have hrem0 : count - i = 0 := by omega
    have hsp : tagBufferSpec bytes view.length pos = .ok curPos := by
      rw [hspec_eq, hrem0]; rfl
    apply step_bind_memory (v := .scalar (.bool false)) (s' := cur)
    · subst hp16; subst hv15
      have hcmp := eval_scalar_cmp_lt_u64 (i1 := 15) (i2 := 9) (a := i) (b := count)
        (args := ctx.arguments) (env := env.set 15 (sizeVal i)) (s := cur)
        (by simp [Control.Env.set]) (by simp [Control.Env.set, hget9]) hi_lt64 hcount_lt
      simpa [hilt] using hcmp
    · decide
    apply step_branch_false
    · exact ref_eval_local (by simp [Control.Env.set]) (by decide)
    apply step_jump (v := .scalar .unit)
    · rfl
    · simp only [VC.onBlock, show (12 : Nat) ≠ 14 by decide, ↓reduceIte, wp, WP.wpTrans]
      exact hretOk curPos cur _ hsp hdecCur hstepCur

theorem tagBuffer_checked (state : State) (decId : Nat) (view : ByteArray.View)
    (bytes : Nat → BitVec 8) (pos : Nat)
    (dec : DecoderState state decId view bytes pos) :
    Triple (invoke Generated.functions Generated.FunctionId.fn_tagBuffer [decoderPtr decId])
      (fun before => before = state)
      (tagBufferPost state decId view bytes pos)
      (fun fault _ => fault = .outOfMemory) := by
  have initialFrame := StackFrame.refl state dec.valid
  have decOlder := dec.older_dec
  have viewOlder := dec.older_view
  change Triple (verify Generated.functions Generated.FunctionId.fn_tagBuffer [decoderPtr decId]
    (fun id env cur => id = 13 ∧ tagBufferInv state decId view bytes pos env cur)) _ _ _
  rw [verify_at _ _ Generated.fn_tagBuffer rfl]
  dsimp only [Generated.fn_tagBuffer]
  machine_vcgen
  · -- vc1: initial uvarint call for count
    clear_accepts
    obtain rfl : state = _ := Eq.symm (by assumption)
    change wp (invoke Generated.functions Generated.FunctionId.fn_uvarint _) _ _ _
    apply (uvarint_spec decId view bytes pos _ _ _).le_wp
    simp only [meet_prop_eq_and, iInf_prop_eq_forall, himp_prop_eq_imp, ofProp_prop_eq, uvarintContract]
    refine ⟨⟨?_, ?_⟩, ⟨?_, ?_⟩⟩
    · machine_normalize [usize, byte]; air_reduce
    · machine_normalize [usize, byte]
      air_reduce; air_byte_prepare; air_record_prepare; decoder_prepare; air_reduce
      air_byte_finish (verbose := false) [
        → DecoderState.stack, → DecoderState.valid, → DecoderState.root,
        Value.hasType, Value.type, Value.valid]
    · intro res s1 huv
      obtain ⟨hres, hstep1⟩ := huv
      have hpre : ∃ mid, StackFrame state mid ∧ DecoderStep decId mid s1 ∧
          state.nextId < mid.nextId ∧
          load mid (.pointer (.pointer false false (.pointer true false decoderType)) ⟨state.nextId, 0⟩) =
            .ok (decoderPtr decId) := by
        refine ⟨_, ?_, hstep1, ?_, ?_⟩
        · machine_normalize [usize, byte]
          air_reduce; air_byte_prepare; air_record_prepare; decoder_prepare; air_reduce
          air_byte_finish (verbose := false) [
            → DecoderState.stack, → DecoderState.valid, → DecoderState.root,
            Value.hasType, Value.type, Value.valid]
        · machine_normalize [usize, byte]
          air_reduce
        · machine_normalize [usize, byte]
          air_reduce
      obtain ⟨mid, hstack0, hstep1m, hlt3_mid, hload3_0⟩ := hpre
      have hstepAll : DecoderStep decId state s1 :=
        (DecoderStep.of_stack hstack0).trans hstep1m
      have hlt3_s1 : state.nextId < s1.nextId := Nat.lt_of_lt_of_le hlt3_mid hstep1m.nextId
      have hload3_1 : load s1 (.pointer (.pointer false false (.pointer true false decoderType)) ⟨state.nextId, 0⟩) =
          .ok (decoderPtr decId) :=
        load_of_lookup_eq hstack0.valid hstep1m.valid (hstep1m.other state.nextId (by omega) hlt3_mid) hload3_0
      constructor
      · intro _
        apply generalize_code_env
        intro env5 henv5
        have hget3_5 : env5 3 = some (.pointer (.pointer false false (.pointer true false decoderType)) ⟨state.nextId, 0⟩) := by
          subst henv5; machine_normalize [usize, byte]; air_reduce
        have hget5_5 : env5 5 = some res := by subst henv5; simp [Control.Env.set]
        cases hspec : uvarintSpec bytes view.length pos with
        | ok count p1 =>
          simp only [hspec] at hres
          rcases hres with ⟨rfl, hdec1⟩
          have hb := uvarintSpec_bounds bytes view.length pos
          simp only [hspec] at hb
          have hcount_lt : count < 2 ^ 64 := hb.1
          apply step_bind_memory (v := .scalar (.bool false)) (s' := s1)
          · exact eval_testError_ok (nonError := false) (sty := .int false 64) (errs := protoErrors)
              (sv := .int false 64 count) (by simpa [okU64] using hget5_5) rfl (uint_scalar_valid hcount_lt)
          · decide
          apply step_branch_false
          · exact ref_eval_local (by simp [Control.Env.set]) (by decide)
          generalize hv9 : sizeVal count = v9
          apply step_bind_memory (v := v9) (s' := s1)
          · subst hv9
            exact eval_unwrapError_ok (sty := .int false 64) (errs := protoErrors) (sv := .int false 64 count)
              (by simp [Control.Env.set, hget5_5, okU64]) rfl (uint_scalar_valid hcount_lt)
          · subst hv9; exact uint_hasType hcount_lt
          -- Allocate local 10 (loop counter i : u64)
          cases halloc : allocate s1 usize with
          | error fault =>
            have hflt : fault = .outOfMemory := allocate_usize_fault s1 fault hdec1.valid halloc
            subst hflt
            apply (VC.bind_spec _ 10 (.pointer true false usize) (.memory (.alloc usize)) _ _ _ _).le_wp s1
            rw [VC.wp_effect]
            simp [VC.effect, MemoryAir.Prim.eval, MemoryAir.Prim.transition, halloc]
            set_option experimental.vcgen true in vcgen (errorOnMissingSpec := false)
            all_goals air_conditions
            machine_normalize
            try rfl
          | ok resAlloc =>
            rcases resAlloc with ⟨ptrI, s2⟩
            obtain ⟨hptrI, hnid12_eq⟩ := allocate_pointer s1 usize ptrI s2 halloc
            subst hptrI
            have hval2 : s2.valid = true := allocate_preserves_valid _ _ _ _ halloc
            have hroot10_2 : RootWritable s2 usize s1.nextId := RootWritable.allocated _ _ _ _ halloc
            have hnid12 : s1.nextId < s2.nextId := by omega
            have hstack12 : StackFrame s1 s2 :=
              (StackFrame.refl s1 hdec1.valid).allocate usize _ s2 halloc
            have hdec2 : DecoderState s2 decId view bytes p1 := hdec1.stack hstack12
            have hstep12 : DecoderStep decId s1 s2 := DecoderStep.of_stack hstack12
            have hstep02 : DecoderStep decId state s2 := hstepAll.trans hstep12
            have hload3_2 : load s2 (.pointer (.pointer false false (.pointer true false decoderType)) ⟨state.nextId, 0⟩) =
                .ok (decoderPtr decId) :=
              load_of_lookup_eq hdec1.valid hval2 (hstep12.other state.nextId (by omega) hlt3_s1) hload3_1
            apply step_bind_memory (v := .pointer (.pointer true false usize) ⟨s1.nextId, 0⟩) (s' := s2)
            · simp only [MemoryAir.Prim.eval, MemoryAir.Prim.transition]
              change (match allocate s1 usize with | .ok (v, s') => (Except.ok v, s') | .error f => (Except.error f, s1)) = _
              rw [halloc]
            · rfl
            -- Store 0 to local 10
            obtain ⟨s3, hstore0⟩ := u64_store_ok hval2 hroot10_2 (by decide : 0 < 2 ^ 64)
            have hload10_3 : load s3 (.pointer (.pointer true false usize) ⟨s1.nextId, 0⟩) = .ok (sizeVal 0) :=
              load_after_store s2 _ _ s3 hstore0
            have ⟨hval3, hnid23, hother23⟩ := store_other_lookup hval2 hstore0
            have hdec3 : DecoderState s3 decId view bytes p1 :=
              store_u64_preserves_decoder hdec2 (by omega) (by omega) hstore0
            have hstep03 : DecoderStep decId state s3 :=
              ⟨hval3, by rw [hnid23]; exact hstep02.nextId, fun id hne hlt =>
                (hother23 id (show id ≠ s1.nextId by omega)).trans (hstep02.other id hne hlt)⟩
            have hload3_3 : load s3 (.pointer (.pointer false false (.pointer true false decoderType)) ⟨state.nextId, 0⟩) =
                .ok (decoderPtr decId) :=
              load_of_lookup_eq hval2 hval3 (hother23 state.nextId (show state.nextId ≠ s1.nextId by omega)) hload3_2
            have hroot10_3 : RootWritable s3 usize s1.nextId :=
              store_preserves_rootWritable hroot10_2 hstore0
            apply step_bind_memory (v := .scalar .unit) (s' := s3)
            · simp only [MemoryAir.Prim.eval, MemoryAir.Prim.transition, MemoryAir.Ref.eval,
                Control.Env.set, Value.valid, Scalar.Value.valid, Scalar.Ty.contains,
                ↓reduceIte, bind, Except.bind]
              have h0 : decide ((Scalar.Ty.int false 64).lower ≤ 0 ∧ 0 < (Scalar.Ty.int false 64).upper) = true := by decide
              simp only [h0, ↓reduceIte]
              have hst : store s2 (Value.pointer (Ty.pointer true false usize) { allocation := s1.nextId })
                  (Value.scalar (Scalar.Value.int false 64 0)) = Except.ok s3 := hstore0
              rw [hst]
            · rfl
            apply step_block
            apply (VC.loop_spec _ 13 _ _ _ _).le_wp s3
            simp only [meet_prop_eq_and, iInf_prop_eq_forall, himp_prop_eq_imp, ofProp_prop_eq]
            refine ⟨⟨trivial, count, 0, p1, s1.nextId, hcount_lt, Nat.zero_le _, hlt3_s1,
              by rw [hnid23]; exact hnid12, ?_, hdec3, hstep03, ?_, ?_, ?_, hload3_3, hload10_3, hroot10_3⟩, ?_⟩
            · simp [tagBufferSpec, hspec]
            · simp [Control.Env.set, hget3_5]
            · subst hv9; simp [Control.Env.set]
            · simp [Control.Env.set]
            · intro curEnv curS ⟨_, hinv⟩
              exact tagBuffer_loop_iter rfl rfl decOlder viewOlder hinv
                (fun endPos s' env' hsp hdec' hstep' => by
                  simp only [VC.onLoop, show (12 : Nat) ≠ 13 by decide, ↓reduceIte]
                  apply (VC.pure_spec _ _ _).le_wp s'
                  apply finish_jump_block (by decide)
                  apply step_ret (v := okUnit)
                  · rfl
                  · exact finish_returned_scope (by decide) (by
                      refine ⟨?_, hstep'.cleanup_step⟩
                      simp [hsp]
                      exact hdec'.cleanup decOlder viewOlder))
                (fun endPos s' hsp hdec' hstep' => by
                  simp only [VC.onLoop]
                  apply (VC.pure_spec _ _ _).le_wp s'
                  exact finish_return_block (finish_returned_scope (by decide) (by
                    refine ⟨?_, hstep'.cleanup_step⟩
                    simp [hsp]
                    exact hdec'.cleanup decOlder viewOlder)))
                (fun endPos s' hsp hdec' hstep' => by
                  simp only [VC.onLoop]
                  apply (VC.pure_spec _ _ _).le_wp s'
                  exact finish_return_block (finish_returned_scope (by decide) (by
                    refine ⟨?_, hstep'.cleanup_step⟩
                    simp [hsp]
                    exact hdec'.cleanup decOlder viewOlder)))
                (fun env' s' hinv' => by
                  apply step_repeat
                  exact ⟨rfl, hinv'⟩)
                (fun s' => by
                  set_option experimental.vcgen true in vcgen (errorOnMissingSpec := false)
                  all_goals air_conditions
                  machine_normalize
                  try rfl)
        | truncated p1 =>
          simp only [hspec] at hres
          rcases hres with ⟨rfl, hdec1⟩
          apply step_bind_memory (v := .scalar (.bool true)) (s' := s1)
          · exact eval_testError_scalar_err (nonError := false) (sty := .int false 64) (errs := protoErrors)
              (name := "Truncated") (by simpa [errU64Truncated] using hget5_5) (by decide)
          · decide
          apply step_branch_true
          · exact ref_eval_local (by simp [Control.Env.set]) (by decide)
          apply step_bind_memory (v := .errorValue .tag protoErrors (some "Truncated")) (s' := s1)
          · exact eval_unwrapError_scalar_err (sty := .int false 64) (errs := protoErrors)
              (name := "Truncated") (by simp [Control.Env.set, hget5_5, errU64Truncated]) (by decide)
          · decide
          apply step_bind_memory (v := errTruncated) (s' := s1)
          · exact eval_wrapError_result (errs := protoErrors) (name := "Truncated")
              (by simp [Control.Env.set]) (by decide)
          · decide
          apply step_ret (v := errTruncated)
          · exact ref_eval_local (by simp [Control.Env.set]) (by decide)
          · exact finish_returned_scope (by decide) (by
              refine ⟨?_, hstepAll.cleanup_step⟩
              simp [tagBufferSpec, hspec]
              exact hdec1.cleanup decOlder viewOlder)
        | overflow p1 =>
          simp only [hspec] at hres
          rcases hres with ⟨rfl, hdec1⟩
          apply step_bind_memory (v := .scalar (.bool true)) (s' := s1)
          · exact eval_testError_scalar_err (nonError := false) (sty := .int false 64) (errs := protoErrors)
              (name := "Overflow") (by simpa [errU64Overflow] using hget5_5) (by decide)
          · decide
          apply step_branch_true
          · exact ref_eval_local (by simp [Control.Env.set]) (by decide)
          apply step_bind_memory (v := .errorValue .tag protoErrors (some "Overflow")) (s' := s1)
          · exact eval_unwrapError_scalar_err (sty := .int false 64) (errs := protoErrors)
              (name := "Overflow") (by simp [Control.Env.set, hget5_5, errU64Overflow]) (by decide)
          · decide
          apply step_bind_memory (v := errOverflow) (s' := s1)
          · exact eval_wrapError_result (errs := protoErrors) (name := "Overflow")
              (by simp [Control.Env.set]) (by decide)
          · decide
          apply step_ret (v := errOverflow)
          · exact ref_eval_local (by simp [Control.Env.set]) (by decide)
          · exact finish_returned_scope (by decide) (by
              refine ⟨?_, hstepAll.cleanup_step⟩
              simp [tagBufferSpec, hspec]
              exact hdec1.cleanup decOlder viewOlder)
      · intro hnotty
        cases hspec : uvarintSpec bytes view.length pos with
        | ok val _ =>
          simp only [hspec] at hres; rcases hres with ⟨rfl, _⟩
          have hb := uvarintSpec_bounds bytes view.length pos; simp only [hspec] at hb
          exact False.elim (hnotty (okU64_hasType_nat hb.1))
        | truncated _ =>
          simp only [hspec] at hres; rcases hres with ⟨rfl, _⟩
          exact False.elim (hnotty (by decide))
        | overflow _ =>
          simp only [hspec] at hres; rcases hres with ⟨rfl, _⟩
          exact False.elim (hnotty (by decide))
    · intro fault s1 hflt
      subst hflt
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
        Value.hasType, Value.type, Value.valid]))

def tagBufferContract (decId : Nat) (view : ByteArray.View)
    (bytes : Nat → BitVec 8) (pos : Nat) :
    MemoryCallMachine.Contract Generated.functions Generated.FunctionId.fn_tagBuffer where
  precondition := fun args state =>
    args = [decoderPtr decId] ∧ DecoderState state decId view bytes pos
  postcondition := fun _ before result after =>
    tagBufferPost before decId view bytes pos result after
  exceptions := fun _ _ fault _ => fault = .outOfMemory
  checked := by
    intro args state h fuel
    obtain ⟨rfl, hdec⟩ := h
    exact sound _ _ _ _ (tagBuffer_checked state decId view bytes pos hdec) state rfl fuel

theorem tagBuffer_spec (decId : Nat) (view : ByteArray.View)
    (bytes : Nat → BitVec 8) (pos : Nat)
    (args : List Value) (post : MemoryCallMachine.Postcondition) (errors : FaultCondition) :
    Triple (invoke Generated.functions Generated.FunctionId.fn_tagBuffer args)
      (fun state => ⌜(tagBufferContract decId view bytes pos).precondition args state⌝ ⊓
        ((⨅ result, ⨅ after, ⌜(tagBufferContract decId view bytes pos).postcondition args state result after⌝ ⇨ post result after) ⊓
         (⨅ fault, ⨅ after, ⌜(tagBufferContract decId view bytes pos).exceptions args state fault after⌝ ⇨ errors fault after)))
      post errors :=
  (tagBufferContract decId view bytes pos).apply args post errors

/-- Postcondition for `decode_tag_buffer`. -/
def decodeTagBufferPost (state : State) (decId : Nat) (view : ByteArray.View)
    (bytes : Nat → BitVec 8) (pos : Nat) : Value → State → Prop :=
  fun result after =>
    (match tagBufferSpec bytes view.length pos with
      | .ok endPos => result = .scalar (.bool true) ∧ DecoderState after decId view bytes endPos
      | .truncated endPos => result = .scalar (.bool false) ∧ DecoderState after decId view bytes endPos
      | .overflow endPos => result = .scalar (.bool false) ∧ DecoderState after decId view bytes endPos) ∧
    DecoderStep decId state after

theorem decode_tag_buffer_checked (state : State) (decId : Nat) (view : ByteArray.View)
    (bytes : Nat → BitVec 8) (pos : Nat)
    (dec : DecoderState state decId view bytes pos) :
    Triple (invoke Generated.functions Generated.FunctionId.fn_decode_tag_buffer [decoderPtr decId])
      (fun before => before = state)
      (decodeTagBufferPost state decId view bytes pos)
      (fun fault _ => fault = .outOfMemory) := by
  have initialFrame := StackFrame.refl state dec.valid
  have decOlder := dec.older_dec
  have viewOlder := dec.older_view
  change Triple (verify Generated.functions Generated.FunctionId.fn_decode_tag_buffer
    [decoderPtr decId] (fun _ _ _ => True)) _ _ _
  rw [verify_at _ _ Generated.fn_decode_tag_buffer rfl]
  dsimp only [Generated.fn_decode_tag_buffer]
  machine_vcgen
  · clear_accepts
    obtain rfl : _ = state := by assumption
    change wp (invoke Generated.functions Generated.FunctionId.fn_tagBuffer _) _ _ _
    apply (tagBuffer_spec decId view bytes pos _ _ _).le_wp
    simp only [meet_prop_eq_and, iInf_prop_eq_forall, himp_prop_eq_imp, ofProp_prop_eq, tagBufferContract]
    refine ⟨⟨?_, ?_⟩, ⟨?_, ?_⟩⟩
    · machine_normalize [usize, byte]; air_reduce
    · machine_normalize [usize, byte]
      air_reduce; air_byte_prepare; air_record_prepare; decoder_prepare; air_reduce
      air_byte_finish (verbose := false) [
        → DecoderState.stack, → DecoderState.valid, → DecoderState.root,
        Value.hasType, Value.type, Value.valid]
    · intro res s1 htb
      obtain ⟨hres, hstep1⟩ := htb
      have hstepAll : DecoderStep decId _ s1 :=
        (DecoderStep.of_stack (initialFrame.trans (by
          machine_normalize [usize, byte]
          air_reduce; air_byte_prepare; air_record_prepare; decoder_prepare; air_reduce
          air_byte_finish (verbose := false) [
            → DecoderState.stack, → DecoderState.valid, → DecoderState.root,
            Value.hasType, Value.type, Value.valid]))).trans hstep1
      constructor
      · intro _
        apply generalize_code_env
        intro env6 henv6
        have hget6 : env6 6 = some res := by subst henv6; simp [Control.Env.set]
        cases hspec : tagBufferSpec bytes view.length pos with
        | ok endPos =>
          simp only [hspec] at hres; rcases hres with ⟨rfl, hdec1⟩
          apply step_bind_memory (v := .scalar (.bool true)) (s' := s1)
          · exact eval_testError_result_ok (nonError := true) (errs := protoErrors)
              (by simpa [okUnit] using hget6)
          · decide
          apply step_branch_true
          · exact ref_eval_local (by simp [Control.Env.set]) (by decide)
          apply step_jump (v := .scalar .unit)
          · rfl
          · apply finish_jump_block (by decide)
            apply step_ret (v := .scalar (.bool true))
            · rfl
            · exact finish_returned_scope (by decide) (by
                refine ⟨?_, hstepAll.cleanup_step⟩
                simp [hspec]
                exact hdec1.cleanup decOlder viewOlder)
        | truncated endPos =>
          simp only [hspec] at hres; rcases hres with ⟨rfl, hdec1⟩
          apply step_bind_memory (v := .scalar (.bool false)) (s' := s1)
          · exact eval_testError_result_err (nonError := true) (errs := protoErrors) (name := "Truncated")
              (by simpa [errTruncated] using hget6) (by decide)
          · decide
          apply step_branch_false
          · exact ref_eval_local (by simp [Control.Env.set]) (by decide)
          apply step_bind_memory (v := .errorValue .tag protoErrors (some "Truncated")) (s' := s1)
          · exact eval_unwrapError_result_err (errs := protoErrors) (name := "Truncated")
              (by simp [Control.Env.set, hget6, errTruncated]) (by decide)
          · decide
          apply step_ret (v := .scalar (.bool false))
          · rfl
          · exact finish_return_block (finish_returned_scope (by decide) (by
              refine ⟨?_, hstepAll.cleanup_step⟩
              simp [hspec]
              exact hdec1.cleanup decOlder viewOlder))
        | overflow endPos =>
          simp only [hspec] at hres; rcases hres with ⟨rfl, hdec1⟩
          apply step_bind_memory (v := .scalar (.bool false)) (s' := s1)
          · exact eval_testError_result_err (nonError := true) (errs := protoErrors) (name := "Overflow")
              (by simpa [errOverflow] using hget6) (by decide)
          · decide
          apply step_branch_false
          · exact ref_eval_local (by simp [Control.Env.set]) (by decide)
          apply step_bind_memory (v := .errorValue .tag protoErrors (some "Overflow")) (s' := s1)
          · exact eval_unwrapError_result_err (errs := protoErrors) (name := "Overflow")
              (by simp [Control.Env.set, hget6, errOverflow]) (by decide)
          · decide
          apply step_ret (v := .scalar (.bool false))
          · rfl
          · exact finish_return_block (finish_returned_scope (by decide) (by
              refine ⟨?_, hstepAll.cleanup_step⟩
              simp [hspec]
              exact hdec1.cleanup decOlder viewOlder))
      · intro hnotty
        cases hspec : tagBufferSpec bytes view.length pos with
        | ok _ => simp [hspec] at hres; rcases hres with ⟨rfl, _⟩; exact False.elim (hnotty (by decide))
        | truncated _ => simp [hspec] at hres; rcases hres with ⟨rfl, _⟩; exact False.elim (hnotty (by decide))
        | overflow _ => simp [hspec] at hres; rcases hres with ⟨rfl, _⟩; exact False.elim (hnotty (by decide))
    · intro fault s1 hflt
      subst hflt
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
        Value.hasType, Value.type, Value.valid]))

end WireDecoders
