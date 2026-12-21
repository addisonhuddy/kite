import WireDecoders.Common

namespace WireDecoders
open Compiler.ZigAir Compiler.ZigAir.Memory MemoryCallMachine Std.WP Lean.Order
open MemoryAir.Verify
set_option maxRecDepth 8192
set_option maxHeartbeats 4000000

theorem DecoderState.older_dec {state : State} {decId : Nat} {view : ByteArray.View}
    {bytes : Nat → BitVec 8} {pos : Nat}
    (dec : DecoderState state decId view bytes pos) : decId < state.nextId :=
  dec.root.older dec.valid

theorem DecoderState.older_view {state : State} {decId : Nat} {view : ByteArray.View}
    {bytes : Nat → BitVec 8} {pos : Nat}
    (dec : DecoderState state decId view bytes pos) : view.address.allocation < state.nextId :=
  dec.region.older dec.valid

theorem load_of_lookup_eq {before after : State} {w m : Bool} {child : Ty} {addr : Address} {value : Value}
    (_beforeValid : before.valid = true) (_afterValid : after.valid = true)
    (sameLookup : after.heap.lookup addr.allocation = before.heap.lookup addr.allocation)
    (loaded : load before (.pointer (.pointer w m child) addr) = .ok value) :
    load after (.pointer (.pointer w m child) addr) = .ok value := by
  have h := load_eq_of_lookup before after w m child addr sameLookup
  rw [h]; exact loaded

theorem DecoderState.stack {before after : State} {decId : Nat} {view : ByteArray.View}
    {bytes : Nat → BitVec 8} {pos : Nat}
    (dec : DecoderState before decId view bytes pos)
    (frame : StackFrame before after) :
    DecoderState after decId view bytes pos where
  valid := frame.valid
  root := dec.root.stack frame
  region := dec.region.stack frame
  contents := dec.contents.stack frame
  disjoint := dec.disjoint
  posBound := dec.posBound
  dataLoad := (LoadStep.stack ⟨dec.dataLoad⟩ frame).equation
  lenLoad := (LoadStep.stack ⟨dec.lenLoad⟩ frame).equation
  posLoad := (LoadStep.stack ⟨dec.posLoad⟩ frame).equation

theorem DecoderState.cleanup {state : State} {mark decId : Nat} {view : ByteArray.View}
    {bytes : Nat → BitVec 8} {pos : Nat}
    (dec : DecoderState state decId view bytes pos)
    (decOlder : decId < mark) (viewOlder : view.address.allocation < mark) :
    DecoderState (Memory.cleanup mark state) decId view bytes pos where
  valid := cleanup_preserves_valid mark state dec.valid
  root := by
    obtain ⟨cell, found, typed, perm⟩ := dec.root
    exact ⟨cell, by rw [cleanup_lookup_older state mark decId decOlder]; exact found, typed, perm⟩
  region := by
    obtain ⟨layout, cell, found, rest⟩ := dec.region
    exact ⟨layout, cell, by rw [cleanup_lookup_older state mark view.address.allocation viewOlder]; exact found, rest⟩
  contents := by
    intro i hi
    have hlookup : (Memory.cleanup mark state).heap.lookup (view.at i).allocation =
        state.heap.lookup (view.at i).allocation :=
      cleanup_lookup_older state mark view.address.allocation viewOlder
    exact load_of_lookup_eq dec.valid (cleanup_preserves_valid mark state dec.valid) hlookup (dec.contents i hi)
  disjoint := dec.disjoint
  posBound := dec.posBound
  dataLoad := load_of_lookup_eq dec.valid (cleanup_preserves_valid mark state dec.valid)
    (cleanup_lookup_older state mark decId decOlder) dec.dataLoad
  lenLoad := load_of_lookup_eq dec.valid (cleanup_preserves_valid mark state dec.valid)
    (cleanup_lookup_older state mark decId decOlder) dec.lenLoad
  posLoad := load_of_lookup_eq dec.valid (cleanup_preserves_valid mark state dec.valid)
    (cleanup_lookup_older state mark decId decOlder) dec.posLoad

theorem DecoderState.byte_element_ptr {state : State} {decId : Nat} {view : ByteArray.View}
    {bytes : Nat → BitVec 8} {pos : Nat}
    (dec : DecoderState state decId view bytes pos) (inside : pos < view.length) :
    sliceElementPointer state (view.slice false) pos = .ok (view.pointer false false pos) := by
  rw [ByteArray.View.slice, sliceElementPointer_in_bounds state false byte view.address view.length pos dec.lenBound inside]
  obtain ⟨layout, cell, found, shaped, _, startBound, endBound, _⟩ := dec.region
  have hroot := root_access state view.address.allocation cell layout false dec.valid found shaped (by omega) (fun h => by cases h)
  have hstart1 : access state view.address ⟨1, 1⟩ false = .ok cell := by
    have h := access_subregion state ⟨view.address.allocation, 0⟩ layout ⟨1, 1⟩ view.address.offset false cell hroot
      (by decide) (by dsimp; omega) (by simp [Nat.mod_one]) (by simp [Nat.mod_one])
    simpa [Nat.zero_add] using h
  have hstart : access state view.address ⟨0, 1⟩ false = .ok cell :=
    access_narrow state view.address ⟨1, 1⟩ 0 false cell hstart1 (by decide)
  have hfin : access state ⟨view.address.allocation, view.address.offset + pos * 1⟩ ⟨1, 1⟩ false = .ok cell := by
    have h := access_subregion state ⟨view.address.allocation, 0⟩ layout ⟨1, 1⟩ (view.address.offset + pos * 1) false cell hroot
      (by decide) (by dsimp; omega) (by simp [Nat.mod_one]) (by simp [Nat.mod_one])
    simpa [Nat.zero_add] using h
  have hel := elementPointer_of_access state false byte view.address pos ⟨1, 1⟩ cell rfl (by decide) hstart hfin
  simpa [ByteArray.View.pointer, ByteArray.View.at, Nat.mul_one] using hel



-- Error-union wrapping/unwrapping reductions for ProtoError.
theorem wrapError_truncated :
    Memory.wrapError protoErrors (.errorValue .tag protoErrors (some "Truncated")) = .ok errTruncated := rfl
theorem wrapError_overflow :
    Memory.wrapError protoErrors (.errorValue .tag protoErrors (some "Overflow")) = .ok errOverflow := rfl
theorem wrapScalarError_truncated (child : Scalar.Ty) :
    Memory.wrapScalarError child protoErrors (.errorValue .tag protoErrors (some "Truncated")) =
      .ok (.errorScalar child protoErrors (.inl "Truncated")) := rfl
theorem wrapScalarError_overflow (child : Scalar.Ty) :
    Memory.wrapScalarError child protoErrors (.errorValue .tag protoErrors (some "Overflow")) =
      .ok (.errorScalar child protoErrors (.inl "Overflow")) := rfl

@[air_simps] theorem prim_eval_testError (nonError : Bool) (ref : MemoryAir.Ref)
    (args : List Value) (env : MemoryAir.Env) (state : State) :
    (MemoryAir.Prim.testError nonError ref).eval args env state =
      (ref.eval env >>= Memory.testError nonError, state) := by
  simp only [MemoryAir.Prim.eval, MemoryAir.Prim.transition, bind, Except.bind]
  cases h1 : ref.eval env with
  | error f => simp
  | ok v => cases h2 : Memory.testError nonError v <;> simp [h2]

@[air_simps] theorem prim_eval_unwrapError (payload : Bool) (ref : MemoryAir.Ref)
    (args : List Value) (env : MemoryAir.Env) (state : State) :
    (MemoryAir.Prim.unwrapError payload ref).eval args env state =
      (ref.eval env >>= Memory.unwrapError payload, state) := by
  simp only [MemoryAir.Prim.eval, MemoryAir.Prim.transition, bind, Except.bind]
  cases h1 : ref.eval env with
  | error f => simp
  | ok v => cases h2 : Memory.unwrapError payload v <;> simp [h2]

@[air_simps] theorem prim_eval_wrapError (allowed : List String) (ref : MemoryAir.Ref)
    (args : List Value) (env : MemoryAir.Env) (state : State) :
    (MemoryAir.Prim.wrapError allowed ref).eval args env state =
      (ref.eval env >>= Memory.wrapError allowed, state) := by
  simp only [MemoryAir.Prim.eval, MemoryAir.Prim.transition, bind, Except.bind]
  cases h1 : ref.eval env with
  | error f => simp
  | ok v => cases h2 : Memory.wrapError allowed v <;> simp [h2]

@[air_simps] theorem prim_eval_wrapScalarError (child : Scalar.Ty) (allowed : List String) (ref : MemoryAir.Ref)
    (args : List Value) (env : MemoryAir.Env) (state : State) :
    (MemoryAir.Prim.wrapScalarError child allowed ref).eval args env state =
      (ref.eval env >>= Memory.wrapScalarError child allowed, state) := by
  simp only [MemoryAir.Prim.eval, MemoryAir.Prim.transition, bind, Except.bind]
  cases h1 : ref.eval env with
  | error f => simp
  | ok v => cases h2 : Memory.wrapScalarError child allowed v <;> simp [h2]

attribute [air_simps] Memory.testError Memory.unwrapError
  wrapError_truncated wrapError_overflow wrapScalarError_truncated wrapScalarError_overflow


theorem load_readonly_of_heap_eq {before after : State} {m : Bool} {child : Ty} {addr : Address} {value : Value}
    (afterValid : after.valid = true) (sameHeap : after.heap = before.heap)
    (loaded : load before (.pointer (.pointer true m child) addr) = .ok value) :
    load after (.pointer (.pointer false m child) addr) = .ok value := by
  have h := load_of_heap_eq afterValid sameHeap loaded
  simpa [load] using h


theorem DecoderState.with_pos_cleanup {before after : State} {mark decId : Nat}
    {view : ByteArray.View} {bytes : Nat → BitVec 8} {pos newPos : Nat}
    (dec : DecoderState before decId view bytes pos)
    (newBound : newPos < addressLimit)
    (decOlder : decId < mark) (viewOlder : view.address.allocation < mark)
    (stored : store before (.pointer (.pointer true false usize) ⟨decId, 16⟩) (sizeVal newPos) = .ok after) :
    DecoderState (Memory.cleanup mark after) decId view bytes newPos :=
  (dec.with_pos newBound stored).cleanup decOlder viewOlder


grind_pattern DecoderState.cleanup => DecoderState (Memory.cleanup mark state) decId view bytes pos
theorem DecoderState.with_pos_step {before after : State} {mark decId : Nat}
    {view : ByteArray.View} {bytes : Nat → BitVec 8} {pos newPos : Nat} {val : Scalar.Value}
    (dec : DecoderState before decId view bytes pos)
    (hv : val = .int false 64 (newPos : Int))
    (newBound : newPos < addressLimit)
    (decOlder : decId < mark) (viewOlder : view.address.allocation < mark)
    (stored : StoreStep before (.pointer (.pointer true false (.scalar (.int false 64))) ⟨decId, 16⟩)
      (.scalar val) after) :
    DecoderState (Memory.cleanup mark after) decId view bytes newPos := by
  subst hv
  exact (dec.with_pos newBound stored.equation).cleanup decOlder viewOlder

grind_pattern DecoderState.with_pos_step =>
  DecoderState (Memory.cleanup mark after) decId view bytes newPos,
  DecoderState before decId view bytes pos,
  StoreStep before (.pointer (.pointer true false (.scalar (.int false 64))) ⟨decId, 16⟩)
    (.scalar val) after

theorem load_after_same_heap {s before after : State} {decId : Nat} {view : ByteArray.View}
    {bytes : Nat → BitVec 8} {pos : Nat} {pointer : Value}
    (frame : StackFrame s before)
    (dec : DecoderState after decId view bytes pos)
    (sameHeap : after.heap = before.heap) :
    load after pointer = load before pointer := by
  have _ := frame.valid; have _ := dec.valid
  simp [load, access, sameHeap]

grind_pattern load_after_same_heap => StackFrame s before, DecoderState after decId view bytes pos, load after pointer

theorem load_readonly_eq {state : State} {m : Bool} {child : Ty} {addr : Address} :
    load state (.pointer (.pointer false m child) addr) =
      load state (.pointer (.pointer true m child) addr) := by
  simp [load]

grind_pattern load_readonly_eq => load state (.pointer (.pointer false m child) addr)


theorem load_of_same_heap_step {before after : State} {pointer value : Value}
    (sameHeap : after.heap = before.heap)
    (afterValid : after.valid = true)
    (loaded : load before pointer = .ok value) :
    load after pointer = .ok value :=
  load_of_heap_eq afterValid sameHeap loaded


theorem stackFrame_trans {a b c : State} (h1 : StackFrame a b) (h2 : StackFrame b c) :
    StackFrame a c := by
  obtain ⟨l1, he1, ho1⟩ := h1.extended
  obtain ⟨l2, he2, ho2⟩ := h2.extended
  refine ⟨h1.initial, h2.valid, Nat.le_trans h1.nextId h2.nextId, l2 ++ l1, ?_, ?_⟩
  · simp [he2, he1, List.append_assoc]
  · intro e hm
    rcases List.mem_append.mp hm with hm2 | hm1
    · exact ⟨(ho2 e hm2).1, Nat.le_trans h1.nextId (ho2 e hm2).2⟩
    · exact ho1 e hm1

theorem DecoderState.byte_load {state : State} {decId : Nat} {view : ByteArray.View}
    {bytes : Nat → BitVec 8} {pos : Nat}
    (dec : DecoderState state decId view bytes pos) (inside : pos < view.length) :
    load state (view.pointer false false pos) = .ok (.scalar (.int false 8 (bytes pos).toNat)) := by
  simpa [ByteArray.number] using dec.contents pos inside

@[simp] theorem okUnit_hasType :
    (Value.errorValue ErrorValueKind.result protoErrors none).hasType
      (Ty.errorValue ErrorValueKind.result protoErrors) = true := by decide
@[simp] theorem errTruncated_hasType :
    (Value.errorValue ErrorValueKind.result protoErrors (some "Truncated")).hasType
      (Ty.errorValue ErrorValueKind.result protoErrors) = true := by decide
@[simp] theorem errOverflow_hasType :
    (Value.errorValue ErrorValueKind.result protoErrors (some "Overflow")).hasType
      (Ty.errorValue ErrorValueKind.result protoErrors) = true := by decide

@[simp] theorem errScalar_truncated_hasType (child : Scalar.Ty) :
    (Value.errorScalar child protoErrors (.inl "Truncated")).hasType
      (Ty.errorScalar child protoErrors) = true := by
  simp [Value.hasType, Value.type, Value.valid, protoErrors]

@[simp] theorem errScalar_overflow_hasType (child : Scalar.Ty) :
    (Value.errorScalar child protoErrors (.inl "Overflow")).hasType
      (Ty.errorScalar child protoErrors) = true := by
  simp [Value.hasType, Value.type, Value.valid, protoErrors]

@[simp] theorem okScalar_hasType (child : Scalar.Ty) (v : Scalar.Value)
    (ht : v.type = child) (hv : v.valid = true) :
    (Value.errorScalar child protoErrors (.inr v)).hasType
      (Ty.errorScalar child protoErrors) = true := by
  simp [Value.hasType, Value.type, Value.valid, Scalar.Value.hasType, ht, hv]


@[simp] theorem wrapScalarError_scalar (child : Scalar.Ty) (v : Scalar.Value)
    (ht : v.type = child) (hv : v.valid = true) :
    Memory.wrapScalarError child protoErrors (.scalar v) =
      .ok (.errorScalar child protoErrors (.inr v)) := by
  simp [Memory.wrapScalarError, Scalar.Value.hasType, ht, hv]

@[simp] theorem wrapScalarError_u8 (b : BitVec 8) :
    Memory.wrapScalarError (.int false 8) protoErrors (.scalar (.int false 8 b.toNat)) =
      .ok (.errorScalar (.int false 8) protoErrors (.inr (.int false 8 b.toNat))) :=
  wrapScalarError_scalar (.int false 8) (.int false 8 b.toNat) rfl (ByteArray.number_valid b)

@[simp] theorem okU8_hasType (b : BitVec 8) :
    (Value.errorScalar (.int false 8) protoErrors (.inr (.int false 8 b.toNat))).hasType
      (Ty.errorScalar (.int false 8) protoErrors) = true :=
  okScalar_hasType (.int false 8) (.int false 8 b.toNat) rfl (ByteArray.number_valid b)

/-- A decoder call may only mutate `decId` and allocate/free temporaries `≥ before.nextId`. -/
structure DecoderStep (decId : Nat) (before after : State) : Prop where
  valid : after.valid = true
  nextId : before.nextId ≤ after.nextId
  other : ∀ id, id ≠ decId → id < before.nextId → after.heap.lookup id = before.heap.lookup id

theorem DecoderStep.refl {decId : Nat} {s : State} (hv : s.valid = true) :
    DecoderStep decId s s :=
  ⟨hv, Nat.le_refl _, fun _ _ _ => rfl⟩

theorem DecoderStep.trans {decId : Nat} {a b c : State}
    (h1 : DecoderStep decId a b) (h2 : DecoderStep decId b c) :
    DecoderStep decId a c :=
  ⟨h2.valid, Nat.le_trans h1.nextId h2.nextId,
    fun id hne hlt => (h2.other id hne (Nat.lt_of_lt_of_le hlt h1.nextId)).trans (h1.other id hne hlt)⟩

private theorem heap_lookup_append_of_fresh (locals rest : Heap) (id : Nat)
    (hfresh : ∀ entry ∈ locals, id ≠ entry.1) :
    Heap.lookup (locals ++ rest) id = Heap.lookup rest id := by
  induction locals with
  | nil => rfl
  | cons hd tl ih =>
    rcases hd with ⟨key, cell⟩
    have hne : key ≠ id := Ne.symm (hfresh (key, cell) (List.mem_cons_self ..))
    have htl : ∀ entry ∈ tl, id ≠ entry.1 := fun e he => hfresh e (List.mem_cons_of_mem _ he)
    simp only [List.cons_append, Heap.lookup_cons, ite_eq_right hne]
    exact ih htl

theorem DecoderStep.of_stack {decId : Nat} {a b : State} (h : StackFrame a b) :
    DecoderStep decId a b := by
  refine ⟨h.valid, h.nextId, ?_⟩
  intro id _ hlt
  obtain ⟨locals, heapEq, owned⟩ := h.extended
  rw [heapEq]
  exact heap_lookup_append_of_fresh locals a.heap id (fun e he => by have := (owned e he).2; omega)

private theorem heap_lookup_replace_ne (heap : Heap) (target id : Nat) (cell : Allocation)
    (hne : id ≠ target) :
    Heap.lookup (Heap.replace heap target cell) id = Heap.lookup heap id := by
  induction heap with
  | nil => rfl
  | cons hd tl ih =>
    rcases hd with ⟨key, c⟩
    by_cases h1 : key = target
    · subst h1
      simp only [Heap.replace_cons, ite_true, Heap.lookup_cons, ite_eq_right (Ne.symm hne)]
      exact ih
    · by_cases h2 : key = id
      · subst h2
        simp only [Heap.replace_cons, ite_eq_right h1, Heap.lookup_cons, ite_true]
      · simp only [Heap.replace_cons, ite_eq_right h1, Heap.lookup_cons, ite_eq_right h2]
        exact ih


theorem DecoderStep.of_decoder_stack {decId : Nat} {view : ByteArray.View} {bytes : Nat → BitVec 8}
    {pos : Nat} {a b : State} (_dec : DecoderState a decId view bytes pos) (h : StackFrame a b) :
    DecoderStep decId a b :=
  DecoderStep.of_stack h

theorem DecoderStep.of_pos_store {decId : Nat} {before after : State} {val : Value}
    (hvalid : before.valid = true)
    (stored : StoreStep before (.pointer (.pointer true false (.scalar (.int false 64))) ⟨decId, 16⟩)
      val after) :
    DecoderStep decId before after := by
  have heq := stored.equation
  have hval : after.valid = true := store_preserves_valid before _ _ after hvalid heq
  have hlay : Ty.layout (Ty.scalar (Scalar.Ty.int false 64)) = some ⟨8, 8⟩ := rfl
  unfold store at heq
  simp only [hlay, bind, Except.bind] at heq
  split at heq
  · cases heq
  · split at heq
    · cases heq
    · cases hacc : access before ⟨decId, 16⟩ ⟨8, 8⟩ true with
      | error e => simp [hacc] at heq
      | ok cell =>
        simp only [hacc] at heq
        cases hw : writeCell cell 16 val with
        | error e => simp [hw] at heq
        | ok cell' =>
          simp only [hw] at heq
          cases heq
          refine ⟨hval, Nat.le_refl _, ?_⟩
          intro id hne _
          exact heap_lookup_replace_ne before.heap decId id cell' hne

theorem DecoderStep.cleanup_step {decId : Nat} {before after : State}
    (h : DecoderStep decId before after) :
    DecoderStep decId before (Memory.cleanup before.nextId after) :=
  ⟨cleanup_preserves_valid before.nextId after h.valid,
   by simpa [Memory.cleanup] using h.nextId,
   fun id hne hlt => by rw [cleanup_lookup_older after before.nextId id hlt]; exact h.other id hne hlt⟩

theorem load_of_decoderStep {decId : Nat} {before after : State} {w m : Bool} {child : Ty}
    {addr : Address} {value : Value}
    (step : DecoderStep decId before after) (hb : before.valid = true)
    (hne : addr.allocation ≠ decId) (hlt : addr.allocation < before.nextId)
    (loaded : load before (.pointer (.pointer w m child) addr) = .ok value) :
    load after (.pointer (.pointer w m child) addr) = .ok value :=
  load_of_lookup_eq hb step.valid (step.other addr.allocation hne hlt) loaded


@[simp] theorem errTag_truncated_hasType :
    (Value.errorValue ErrorValueKind.tag protoErrors (some "Truncated")).hasType
      (Ty.errorValue ErrorValueKind.tag protoErrors) = true := by decide
@[simp] theorem errTag_overflow_hasType :
    (Value.errorValue ErrorValueKind.tag protoErrors (some "Overflow")).hasType
      (Ty.errorValue ErrorValueKind.tag protoErrors) = true := by decide

grind_pattern DecoderStep.of_pos_store =>
  StoreStep before (.pointer (.pointer true false (.scalar (.int false 64))) ⟨decId, 16⟩) val after

grind_pattern DecoderStep.cleanup_step =>
  DecoderStep decId before (Memory.cleanup before.nextId after)


theorem DecoderStep.of_stack_pos_store_cleanup {decId : Nat} {s mid after : State} {val : Value}
    (h1 : StackFrame s mid)
    (stored : StoreStep mid (.pointer (.pointer true false (.scalar (.int false 64))) ⟨decId, 16⟩) val after) :
    DecoderStep decId s (Memory.cleanup s.nextId after) :=
  ((DecoderStep.of_stack h1).trans (DecoderStep.of_pos_store h1.valid stored)).cleanup_step

grind_pattern DecoderStep.of_stack_pos_store_cleanup =>
  DecoderStep decId s (Memory.cleanup s.nextId after),
  StackFrame s mid,
  StoreStep mid (.pointer (.pointer true false (.scalar (.int false 64))) ⟨decId, 16⟩) val after


theorem DecoderState.slice_hasType {state : State} {decId : Nat} {view : ByteArray.View}
    {bytes : Nat → BitVec 8} {pos : Nat}
    (dec : DecoderState state decId view bytes pos) :
    (view.slice false).hasType (.slice false byte) = true :=
  load_hasType state true false (.slice false byte) ⟨decId, 0⟩ (view.slice false) dec.dataLoad


theorem DecoderState.pos_unique {state : State} {decId : Nat} {view : ByteArray.View}
    {bytes : Nat → BitVec 8} {pos1 pos2 : Nat}
    (d1 : DecoderState state decId view bytes pos1)
    (d2 : DecoderState state decId view bytes pos2) : pos1 = pos2 := by
  have h := d1.posLoad.symm.trans d2.posLoad
  injection h with h
  injection h with h
  injection h with h
  omega

theorem u64_valid (v : Nat) (hv : v < 2 ^ 64) : (Scalar.Value.int false 64 v).valid = true := by
  have h := usize_typed v (by simpa [addressLimit] using hv)
  exact ((Bool.and_eq_true _ _).mp h).2

@[simp] theorem okU64_hasType (v : Nat) (hv : v < 2 ^ 64) :
    (Value.errorScalar (.int false 64) protoErrors (.inr (.int false 64 v))).hasType
      (Ty.errorScalar (.int false 64) protoErrors) = true :=
  okScalar_hasType (.int false 64) (.int false 64 v) rfl (u64_valid v hv)

@[simp] theorem wrapScalarError_u64 (v : Nat) (hv : v < 2 ^ 64) :
    Memory.wrapScalarError (.int false 64) protoErrors (.scalar (.int false 64 v)) =
      .ok (.errorScalar (.int false 64) protoErrors (.inr (.int false 64 v))) :=
  wrapScalarError_scalar (.int false 64) (.int false 64 v) rfl (u64_valid v hv)

theorem RootWritable.of_decoderStep {decId id : Nat} {ty : Ty} {before after : State}
    (rw : RootWritable before ty id) (step : DecoderStep decId before after)
    (hne : id ≠ decId) (hlt : id < before.nextId) :
    RootWritable after ty id := by
  obtain ⟨cell, found, typed, perm⟩ := rw
  exact ⟨cell, by rw [step.other id hne hlt]; exact found, typed, perm⟩


theorem allocate_u8_fault (state : State) (fault : Fault) (valid : state.valid = true)
    (failed : allocate state byte = .error fault) : fault = .outOfMemory :=
  allocate_fault_of_layout state byte ⟨1, 1⟩ fault valid rfl failed

theorem RootWritable.u8_store_no_fault (state : State) (id : Nat) (value : Value) (fault : Fault)
    (valid : state.valid = true) (cap : RootWritable state byte id) (typed : value.hasType byte = true)
    (failed : store state (.pointer (.pointer true false byte) ⟨id, 0⟩) value = .error fault) : False :=
  cap.store_no_fault state byte id value ⟨1, 1⟩ fault valid typed rfl (by decide) failed

theorem store_root_lookup_ne {before after : State} {ty : Ty} {target id : Nat} {val : Value}
    (stored : store before (.pointer (.pointer true false ty) ⟨target, 0⟩) val = .ok after)
    (hne : id ≠ target) :
    after.heap.lookup id = before.heap.lookup id ∧ after.nextId = before.nextId := by
  unfold store at stored
  cases hlay : ty.layout with
  | none => simp [hlay] at stored; split at stored <;> cases stored
  | some lay =>
    simp only [hlay, bind, Except.bind] at stored
    split at stored
    · cases stored
    · split at stored
      · cases stored
      · cases hacc : access before ⟨target, 0⟩ lay true with
        | error e => simp [hacc] at stored
        | ok cell =>
          simp only [hacc] at stored
          cases hw : writeCell cell 0 val with
          | error e => simp [hw] at stored
          | ok cell' =>
            simp only [hw] at stored
            simp only [Except.ok.injEq] at stored; subst stored
            exact ⟨heap_lookup_replace_ne before.heap target id cell' hne, rfl⟩

theorem DecoderState.of_local_store {before after : State} {decId target : Nat}
    {view : ByteArray.View} {bytes : Nat → BitVec 8} {pos : Nat} {ty : Ty} {val : Value}
    (dec : DecoderState before decId view bytes pos)
    (hdec : decId ≠ target) (hview : view.address.allocation ≠ target)
    (stored : store before (.pointer (.pointer true false ty) ⟨target, 0⟩) val = .ok after) :
    DecoderState after decId view bytes pos := by
  have hval := store_preserves_valid before _ _ after dec.valid stored
  have hd := (store_root_lookup_ne stored hdec).1
  have hv := (store_root_lookup_ne stored hview).1
  exact {
    valid := hval
    root := by
      obtain ⟨cell, found, typed, perm⟩ := dec.root
      exact ⟨cell, by rw [hd]; exact found, typed, perm⟩
    region := by
      obtain ⟨layout, cell, found, rest⟩ := dec.region
      exact ⟨layout, cell, by rw [hv]; exact found, rest⟩
    contents := fun i hi => load_of_lookup_eq dec.valid hval hv (dec.contents i hi)
    disjoint := dec.disjoint
    posBound := dec.posBound
    dataLoad := load_of_lookup_eq dec.valid hval hd dec.dataLoad
    lenLoad := load_of_lookup_eq dec.valid hval hd dec.lenLoad
    posLoad := load_of_lookup_eq dec.valid hval hd dec.posLoad
  }

theorem DecoderStep.of_local_store {decId target : Nat} {state before after : State}
    {ty : Ty} {val : Value}
    (hstep : DecoderStep decId state before)
    (hfresh : state.nextId ≤ target)
    (stored : store before (.pointer (.pointer true false ty) ⟨target, 0⟩) val = .ok after) :
    DecoderStep decId state after := by
  have hval := store_preserves_valid before _ _ after hstep.valid stored
  have hnid : after.nextId = before.nextId := (store_root_lookup_ne stored (by omega : target + 1 ≠ target)).2
  have hle := hstep.nextId
  refine ⟨hval, by omega, ?_⟩
  intro id hne hlt
  have hlu := (store_root_lookup_ne stored (by omega : id ≠ target)).1
  exact hlu.trans (hstep.other id hne hlt)

theorem step_bind_memory {ctx : VC.Context} {id : Nat} {ty : Ty} {prim : MemoryAir.Prim}
    {next : MemoryCallMachine.Code} {env : MemoryAir.Env} {post : VC.Post} {errors : Exceptions}
    {s s' : State} {v : Value}
    (heval : prim.eval ctx.arguments env s = (.ok v, s'))
    (hty : v.hasType ty = true)
    (hnext : wp (VC.Action.code ctx next (env.set id v)) post errors s') :
    wp (VC.Action.code ctx (.bind id ty (.memory prim) next) env) post errors s := by
  apply (VC.bind_spec ctx id ty (.memory prim) next env post errors).le_wp s
  rw [VC.wp_effect]
  simp only [VC.effect, heval, meet_prop_eq_and, himp_prop_eq_imp, ofProp_prop_eq]
  exact ⟨fun _ => hnext, fun h => absurd hty h⟩

theorem step_branch_true {ctx : VC.Context} {ref : MemoryAir.Ref} {yes no : MemoryCallMachine.Code}
    {env : MemoryAir.Env} {post : VC.Post} {errors : Exceptions} {s : State}
    (href : ref.eval env = .ok (.scalar (.bool true)))
    (hyes : wp (VC.Action.code ctx yes env) post errors s) :
    wp (VC.Action.code ctx (.branch ref yes no) env) post errors s := by
  apply (VC.branch_spec ctx ref yes no env post errors).le_wp s
  change (match ref.eval env with
    | .ok value => wp (VC.choose ctx value yes no env) post errors s
    | .error fault => errors fault s)
  rw [href]
  exact hyes

theorem step_branch_false {ctx : VC.Context} {ref : MemoryAir.Ref} {yes no : MemoryCallMachine.Code}
    {env : MemoryAir.Env} {post : VC.Post} {errors : Exceptions} {s : State}
    (href : ref.eval env = .ok (.scalar (.bool false)))
    (hno : wp (VC.Action.code ctx no env) post errors s) :
    wp (VC.Action.code ctx (.branch ref yes no) env) post errors s := by
  apply (VC.branch_spec ctx ref yes no env post errors).le_wp s
  change (match ref.eval env with
    | .ok value => wp (VC.choose ctx value yes no env) post errors s
    | .error fault => errors fault s)
  rw [href]
  exact hno

theorem step_ret {ctx : VC.Context} {ref : MemoryAir.Ref} {env : MemoryAir.Env}
    {post : VC.Post} {errors : Exceptions} {s : State} {v : Value}
    (href : ref.eval env = .ok v)
    (hpost : post (.returned v) s) :
    wp (VC.Action.code ctx (.ret ref) env) post errors s := by
  apply (VC.ret_spec ctx ref env post errors).le_wp s
  change (match ref.eval env with
    | .ok value => post (.returned value) s
    | .error fault => errors fault s)
  rw [href]
  exact hpost

theorem step_repeat {ctx : VC.Context} {target : Nat} {env : MemoryAir.Env}
    {post : VC.Post} {errors : Exceptions} {s : State}
    (hpost : post (.repeated target env) s) :
    wp (VC.Action.code ctx (.repeat rfl target) env) post errors s :=
  (VC.repeat_spec ctx target env post errors).le_wp s hpost

theorem step_block {ctx : VC.Context} {id : Nat} {ty : Ty} {body next : MemoryCallMachine.Code}
    {env : MemoryAir.Env} {post : VC.Post} {errors : Exceptions} {s : State}
    (h : wp (VC.Action.code ctx body env) (fun flow => wp (VC.onBlock ctx id ty next flow) post errors) errors s) :
    wp (VC.Action.code ctx (.block id ty body next) env) post errors s :=
  (VC.block_spec ctx id ty body next env post errors).le_wp s h

theorem step_jump {ctx : VC.Context} {target : Nat} {ref : MemoryAir.Ref}
    {env : MemoryAir.Env} {post : VC.Post} {errors : Exceptions} {s : State} {v : Value}
    (href : ref.eval env = .ok v)
    (hpost : post (.jumped target v env) s) :
    wp (VC.Action.code ctx (.jump target ref) env) post errors s := by
  apply (VC.jump_spec ctx target ref env post errors).le_wp s
  change (match ref.eval env with
    | .ok value => post (.jumped target value env) s
    | .error fault => errors fault s)
  rw [href]
  exact hpost

theorem RootWritable.store_ok {s : State} {ty : Ty} {id : Nat} {val : Value} {lay : Layout}
    (hvalid : s.valid = true) (hrw : RootWritable s ty id) (hlay : ty.layout = some lay)
    (hpos : 0 < lay.bytes) (hty : val.hasType ty = true) :
    ∃ after, store s (.pointer (.pointer true false ty) ⟨id, 0⟩) val = .ok after := by
  cases h : store s (.pointer (.pointer true false ty) ⟨id, 0⟩) val with
  | ok after => exact ⟨after, rfl⟩
  | error fault => exact absurd h (RootWritable.store_no_fault s ty id val lay fault hvalid hrw hty hlay hpos)

elab "decoder_prepare" : tactic => Lean.Elab.Tactic.liftMetaTactic fun goal =>
  saturateFacts goal #[
    ``DecoderState.stack, ``DecoderState.valid, ``DecoderState.root,
    ``DecoderState.dataLoad, ``DecoderState.lenLoad, ``DecoderState.posLoad,
    ``decoder_field_data, ``decoder_field_pos,
    ``load_of_same_heap_step, ``stackFrame_trans,
    ``DecoderState.byte_element_ptr, ``DecoderState.byte_load,
    ``DecoderStep.of_decoder_stack, ``DecoderStep.of_pos_store, ``DecoderStep.trans, ``DecoderStep.cleanup_step] 4

end WireDecoders
