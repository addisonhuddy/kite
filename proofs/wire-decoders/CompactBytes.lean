import WireDecoders.Uvarint
import WireDecoders.Need

namespace WireDecoders

open Compiler.ZigAir
open Compiler.ZigAir.Memory
open Compiler.ZigAir.MemoryCallMachine
open MemoryAir.Verify
open Std.WP Lean.Order
set_option maxRecDepth 131072
set_option maxHeartbeats 8000000

abbrev errU8Overflow : Value :=
  .errorScalar (.int false 8) protoErrors (.inl "Overflow")

abbrev slicePtrVal (id : Nat) : Value :=
  .pointer (.pointer true false (.slice false byte)) ⟨id, 0⟩

abbrev u8PtrVal (id : Nat) : Value :=
  .pointer (.pointer true false byte) ⟨id, 0⟩

/-- The end address of `view` fits strictly below `addressLimit` (so zero-length slicing at `view.length` has a valid base pointer). -/
def ViewEndInAddressSpace (state : State) (view : ByteArray.View) : Prop :=
  ∃ cell, state.heap.lookup view.address.allocation = some cell ∧
    cell.base + view.address.offset + view.length < addressLimit

theorem ViewEndInAddressSpace.of_lookup {s1 s2 : State} {view : ByteArray.View}
    (h : ViewEndInAddressSpace s1 view)
    (hlk : s2.heap.lookup view.address.allocation = s1.heap.lookup view.address.allocation) :
    ViewEndInAddressSpace s2 view := by
  obtain ⟨cell, hfound, hlt⟩ := h
  exact ⟨cell, hlk.trans hfound, hlt⟩

inductive CompactSpanResult where
  | okNull (endPos : Nat)
  | okSlice (start len endPos : Nat)
  | truncated (endPos : Nat)
  | overflow (endPos : Nat)

def compactSpanSpec (bytes : Nat → BitVec 8) (bufLen pos : Nat) : CompactSpanResult :=
  match uvarintSpec bytes bufLen pos with
  | .truncated pos1 => .truncated pos1
  | .overflow pos1 => .overflow pos1
  | .ok raw pos1 =>
    if raw = 0 then .okNull pos1
    else
      let len := raw - 1
      if pos1 ≤ bufLen ∧ len ≤ bufLen - pos1 then .okSlice pos1 len (pos1 + len)
      else .truncated pos1

theorem compactSpanSpec_okNull_bounds {bytes : Nat → BitVec 8} {bufLen pos endPos : Nat}
    (h : compactSpanSpec bytes bufLen pos = .okNull endPos) :
    pos ≤ endPos ∧ endPos ≤ bufLen := by
  have hb := uvarintSpec_bounds bytes bufLen pos
  unfold compactSpanSpec at h
  cases hu : uvarintSpec bytes bufLen pos with
  | truncated _ | overflow _ => simp [hu] at h
  | ok raw pos1 =>
    simp only [hu] at h hb
    split at h
    · cases h; omega
    · split at h <;> cases h

theorem compactSpanSpec_okSlice_bounds {bytes : Nat → BitVec 8} {bufLen pos start len endPos : Nat}
    (h : compactSpanSpec bytes bufLen pos = .okSlice start len endPos) :
    pos ≤ start ∧ start + len = endPos ∧ endPos ≤ bufLen := by
  have hb := uvarintSpec_bounds bytes bufLen pos
  unfold compactSpanSpec at h
  cases hu : uvarintSpec bytes bufLen pos with
  | truncated _ | overflow _ => simp [hu] at h
  | ok raw pos1 =>
    simp only [hu] at h hb
    split at h
    · cases h
    · split at h
      · cases h; omega
      · cases h

theorem compactSpanSpec_truncated_bounds {bytes : Nat → BitVec 8} {bufLen pos endPos : Nat}
    (hle : pos ≤ bufLen)
    (h : compactSpanSpec bytes bufLen pos = .truncated endPos) :
    pos ≤ endPos ∧ endPos ≤ bufLen := by
  have hb := uvarintSpec_bounds bytes bufLen pos
  unfold compactSpanSpec at h
  cases hu : uvarintSpec bytes bufLen pos with
  | truncated pos1 =>
    simp [hu] at h hb; subst h; omega
  | overflow _ => simp [hu] at h
  | ok raw pos1 =>
    simp only [hu] at h hb
    split at h
    · cases h
    · split at h
      · cases h
      · cases h; omega

theorem compactSpanSpec_overflow_bounds {bytes : Nat → BitVec 8} {bufLen pos endPos : Nat}
    (h : compactSpanSpec bytes bufLen pos = .overflow endPos) :
    pos ≤ endPos ∧ endPos ≤ bufLen := by
  have hb := uvarintSpec_bounds bytes bufLen pos
  unfold compactSpanSpec at h
  cases hu : uvarintSpec bytes bufLen pos with
  | truncated _ => simp [hu] at h
  | overflow pos1 =>
    simp [hu] at h hb; subst h; omega
  | ok raw pos1 =>
    simp only [hu] at h
    split at h
    · cases h
    · split at h <;> cases h

structure DecoderOutStep (decId outId : Nat) (before after : State) : Prop where
  valid : after.valid = true
  nextId : before.nextId ≤ after.nextId
  other : ∀ id, id ≠ decId → id ≠ outId → id < before.nextId →
    after.heap.lookup id = before.heap.lookup id

theorem DecoderOutStep.trans {decId outId : Nat} {s1 s2 s3 : State}
    (h12 : DecoderOutStep decId outId s1 s2) (h23 : DecoderOutStep decId outId s2 s3) :
    DecoderOutStep decId outId s1 s3 where
  valid := h23.valid
  nextId := Nat.le_trans h12.nextId h23.nextId
  other := fun id hne1 hne2 hlt =>
    (h23.other id hne1 hne2 (Nat.lt_of_lt_of_le hlt h12.nextId)).trans (h12.other id hne1 hne2 hlt)

theorem DecoderOutStep.of_decoderStep {decId outId : Nat} {before after : State}
    (h : DecoderStep decId before after) : DecoderOutStep decId outId before after :=
  ⟨h.valid, h.nextId, fun id hne1 _ hlt => h.other id hne1 hlt⟩

theorem DecoderOutStep.cleanup_step {decId outId : Nat} {before after : State}
    (h : DecoderOutStep decId outId before after) :
    DecoderOutStep decId outId before (Memory.cleanup before.nextId after) :=
  ⟨cleanup_preserves_valid before.nextId after h.valid,
   by simpa [Memory.cleanup] using h.nextId,
   fun id hne1 hne2 hlt => by
     rw [cleanup_lookup_older after before.nextId id hlt]
     exact h.other id hne1 hne2 hlt⟩

private theorem view_access_sub {state : State} {view : ByteArray.View} {start len : Nat}
    (hvalid : state.valid = true) (hreg : ByteArray.Region state view false)
    (hend : ViewEndInAddressSpace state view)
    (hbound : start + len ≤ view.length) :
    ∃ cell, access state (view.at start) ⟨len, 1⟩ false = .ok cell := by
  obtain ⟨region, cell, found, shape, _, vstart, vsize, _⟩ := hreg
  obtain ⟨cell', found', hendLt⟩ := hend
  have hcell : cell' = cell := Option.some.inj (found'.symm.trans found)
  subst cell'
  obtain ⟨_, positive, layout, shaped, _, bounded, limit⟩ := valid_lookup state _ cell hvalid found
  cases Option.some.inj (shaped.symm.trans shape)
  refine ⟨cell, ?_⟩
  unfold access
  simp only [found, shape, Bool.false_and, Bool.false_eq_true, ↓reduceIte,
    ByteArray.View.at, Nat.mod_one]
  have hcond : ¬(cell.base = 0 ∨ cell.base + region.bytes > addressLimit ∨
      cell.base + (view.address.offset + start) ≥ addressLimit ∨
      view.address.offset + start + len > region.bytes ∨ 0 ≠ 0) := by omega
  simp only [ite_eq_right hcond]

private theorem region_offset_le {state : State} {view : ByteArray.View} {index : Nat}
    (hvalid : state.valid = true) (hreg : ByteArray.Region state view false)
    (hend : ViewEndInAddressSpace state view)
    (inside : index ≤ view.length) :
    offsetPointer state false (.pointer (.pointer false true byte) view.address) index =
      .ok (.pointer (.pointer false true byte) (view.at index)) := by
  have live := hreg
  obtain ⟨region, cell, found, shape, _, vstart, vsize, _⟩ := hreg
  obtain ⟨cell', found', hendLt⟩ := hend
  have hcell : cell' = cell := Option.some.inj (found'.symm.trans found)
  subst cell'
  obtain ⟨_, positive, layout, shaped, _, bounded, limit⟩ := valid_lookup state _ cell hvalid found
  cases Option.some.inj (shaped.symm.trans shape)
  obtain ⟨baseCell, hbase⟩ := view_access_sub hvalid live ⟨cell, found, hendLt⟩ (start := 0) (len := 0) (by omega)
  simp only [ByteArray.View.at, Nat.add_zero] at hbase
  have hbc : baseCell = cell := Option.some.inj ((access_success_region _ _ _ _ _ hbase).1.symm.trans found)
  subst baseCell
  obtain ⟨tgtCell, htgt⟩ := view_access_sub hvalid live ⟨cell, found, hendLt⟩ (start := index) (len := 0) (by omega)
  have rawBound : ¬((cell.base : Int) + view.address.offset + index < 0 ∨
      (cell.base : Int) + view.address.offset + index ≥ addressLimit) := by omega
  have lower : ¬((cell.base : Int) + view.address.offset + index < cell.base) := by omega
  have hoff : ((cell.base : Int) + view.address.offset + index).toNat - cell.base = view.address.offset + index := by omega
  simp only [offsetPointer, Ty.layout, Ty.leafLayout, Nat.reduceEqDiff, Bool.false_eq_true, ↓reduceIte,
    hbase, bind, Except.bind, Nat.mul_one, ite_eq_right rawBound, ite_eq_right lower, hoff]
  simp only [ByteArray.View.at] at htgt ⊢
  rw [htgt]

private theorem region_makeSlice_sub {state : State} {view : ByteArray.View} {start len : Nat}
    (hvalid : state.valid = true) (hreg : ByteArray.Region state view false)
    (hend : ViewEndInAddressSpace state view)
    (hbound : start + len ≤ view.length) :
    makeSlice state (.slice false byte) (.pointer (.pointer false true byte) (view.at start)) len =
      .ok (.slice (.slice false byte) (view.at start) len) := by
  have hvlen := hreg.width hvalid
  have hsmall : ¬len ≥ addressLimit := by omega
  obtain ⟨_, hacc⟩ := view_access_sub hvalid hreg hend hbound
  simp only [makeSlice, Bool.not_false, Bool.false_and, Bool.false_eq_true, ne_self_iff_false,
    or_self, ↓reduceIte, ite_eq_right hsmall, Ty.layout, Ty.leafLayout, Nat.reduceEqDiff,
    Nat.mul_one, hacc, bind, Except.bind]

private theorem eval_sub_unchecked_const {args : List Value} {env : MemoryAir.Env} {s : State}
    {id w a b : Nat}
    (hget : env id = some (.scalar (.int false w a)))
    (ha : a < 2 ^ w) (hb : b < 2 ^ w) (hle : b ≤ a) :
    (MemoryAir.Prim.scalar (.arithmetic .sub .unchecked (.local id) (.constant (.int false w b)))).eval args env s =
      (.ok (.scalar (.int false w (a - b))), s) := by
  have hva : (Scalar.Value.int false w a).valid = true := uint_scalar_valid ha
  have hvb : (Scalar.Value.int false w b).valid = true := uint_scalar_valid hb
  have hin : (Scalar.Ty.int false w).contains (a - b : Nat) = true := uint_scalar_valid (by omega)
  simp only [MemoryAir.Prim.eval, MemoryAir.Prim.transition, MemoryAir.scalarEnv,
    Scalar.Prim.eval, Scalar.Ref.eval, Scalar.Arithmetic.eval, Scalar.integer,
    hget, hva, hvb, ↓reduceIte, bind, Except.bind]
  have hcast : ((a : Int) - (b : Int)) = ((a - b : Nat) : Int) := by omega
  simp only [hcast, hin, ↓reduceIte, and_self, reduceCtorEq]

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

private theorem eval_slicePtr {args : List Value} {env : MemoryAir.Env} {s : State}
    {id : Nat} {view : ByteArray.View}
    (hget : env id = some (view.slice false)) (hlen : view.length < addressLimit) :
    (MemoryAir.Prim.slicePtr (.local id)).eval args env s =
      (.ok (.pointer (.pointer false true byte) view.address), s) := by
  have hv : (Value.slice (.slice false ByteArray.byte) view.address view.length).valid = true := by
    simp only [Value.valid, decide_eq_true_eq]
    exact hlen
  simp only [MemoryAir.Prim.eval, MemoryAir.Prim.transition, MemoryAir.Ref.eval,
    ByteArray.View.slice] at hget ⊢
  simp only [hget, hv, ↓reduceIte, bind, Except.bind]

private theorem lt_two_pow_64_of_le_addressLimit {a b : Nat} (hle : a ≤ b) (hb : b < addressLimit) :
    a < 2 ^ 64 := Nat.lt_of_le_of_lt hle hb

private theorem ref_natural_u64 {env : MemoryAir.Env} {id n : Nat}
    (hget : env id = some (.scalar (.int false 64 n))) (hn : n < 2 ^ 64) :
    MemoryAir.Ref.natural (.local id) env = .ok n := by
  have hev : MemoryAir.Ref.eval (.local id) env = .ok (.scalar (.int false 64 n)) :=
    ref_eval_local hget (uint_valid hn)
  simp only [MemoryAir.Ref.natural, hev, bind, Except.bind, Int.toNat_natCast]

private theorem eval_offsetPointer_le {args : List Value} {env : MemoryAir.Env} {s : State}
    {pId iId index : Nat} {view : ByteArray.View}
    (hvalid : s.valid = true) (hreg : ByteArray.Region s view false)
    (hend : ViewEndInAddressSpace s view)
    (hp : env pId = some (.pointer (.pointer false true byte) view.address))
    (hi : env iId = some (.scalar (.int false 64 index)))
    (hidx : index ≤ view.length) :
    (MemoryAir.Prim.offsetPointer false (.local pId) (.local iId)).eval args env s =
      (.ok (.pointer (.pointer false true byte) (view.at index)), s) := by
  have hlen := hreg.width hvalid
  have hidx_lt : index < 2 ^ 64 := lt_two_pow_64_of_le_addressLimit hidx hlen
  have hoff := region_offset_le hvalid hreg hend hidx
  have hnat := ref_natural_u64 hi hidx_lt
  simp only [MemoryAir.Prim.eval, MemoryAir.Prim.transition, MemoryAir.Ref.eval,
    hp, Value.valid, ↓reduceIte, hnat, hoff, bind, Except.bind]

private theorem eval_checkBounds_slice {args : List Value} {env : MemoryAir.Env} {s : State}
    {sId eId slId start finish : Nat} {view : ByteArray.View}
    (hs : env sId = some (.scalar (.int false 64 start)))
    (he : env eId = some (.scalar (.int false 64 finish)))
    (hsl : env slId = some (view.slice false))
    (hlen : view.length < addressLimit)
    (h1 : start ≤ finish) (h2 : finish ≤ view.length) :
    (MemoryAir.Prim.checkBounds (.local sId) (.local eId) (.slice (.local slId))).eval args env s =
      (.ok (.scalar .unit), s) := by
  have hst_lt : start < 2 ^ 64 := lt_two_pow_64_of_le_addressLimit (Nat.le_trans h1 h2) hlen
  have hfn_lt : finish < 2 ^ 64 := lt_two_pow_64_of_le_addressLimit h2 hlen
  have hvsl : (Value.slice (.slice false ByteArray.byte) view.address view.length).valid = true := by
    simp only [Value.valid, decide_eq_true_eq]; exact hlen
  have hns := ref_natural_u64 hs hst_lt
  have hne := ref_natural_u64 he hfn_lt
  have hbd : MemoryAir.Bound.eval (.slice (.local slId)) env = .ok (some view.length) := by
    simp only [ByteArray.View.slice] at hsl
    simp only [MemoryAir.Bound.eval, MemoryAir.Ref.eval, hsl, hvsl, ↓reduceIte, bind, Except.bind]
  simp only [MemoryAir.Prim.eval, MemoryAir.Prim.transition, hns, hne, hbd,
    checkSliceBounds, h1, h2, Option.isNone_some, Option.any_some, decide_true, or_true,
    and_self, ↓reduceIte, bind, Except.bind]

private theorem eval_makeSlice_sub {args : List Value} {env : MemoryAir.Env} {s : State}
    {pId lId start len : Nat} {view : ByteArray.View}
    (hvalid : s.valid = true) (hreg : ByteArray.Region s view false)
    (hend : ViewEndInAddressSpace s view)
    (hp : env pId = some (.pointer (.pointer false true byte) (view.at start)))
    (hl : env lId = some (.scalar (.int false 64 len)))
    (hbound : start + len ≤ view.length) :
    (MemoryAir.Prim.slice (.slice false byte) (.local pId) (.local lId)).eval args env s =
      (.ok (.slice (.slice false byte) (view.at start) len), s) := by
  have hlen := hreg.width hvalid
  have hlen_lt : len < 2 ^ 64 := lt_two_pow_64_of_le_addressLimit (Nat.le_trans (Nat.le_add_left _ _) hbound) hlen
  have hmk := region_makeSlice_sub hvalid hreg hend hbound
  have hnl := ref_natural_u64 hl hlen_lt
  simp only [MemoryAir.Prim.eval, MemoryAir.Prim.transition, MemoryAir.Ref.eval,
    hp, Value.valid, ↓reduceIte, hnl, hmk, bind, Except.bind]

private theorem eval_testError_err {args : List Value} {env : MemoryAir.Env} {s : State}
    {id : Nat} {sty : Scalar.Ty} {errs : List String} {name : String}
    (hget : env id = some (.errorScalar sty errs (.inl name)))
    (hmem : name ∈ errs) :
    (MemoryAir.Prim.testError false (.local id)).eval args env s =
      (.ok (.scalar (.bool true)), s) := by
  have hval : (Value.errorScalar sty errs (.inl name)).valid = true := by
    simp [Value.valid, hmem]
  simp only [MemoryAir.Prim.eval, MemoryAir.Prim.transition, ref_eval_local hget hval,
    Memory.testError, bind, Except.bind]
  rfl

private theorem eval_unwrapError_err {args : List Value} {env : MemoryAir.Env} {s : State}
    {id : Nat} {sty : Scalar.Ty} {errs : List String} {name : String}
    (hget : env id = some (.errorScalar sty errs (.inl name)))
    (hmem : name ∈ errs) :
    (MemoryAir.Prim.unwrapError false (.local id)).eval args env s =
      (.ok (.errorValue .tag errs (some name)), s) := by
  have hval : (Value.errorScalar sty errs (.inl name)).valid = true := by
    simp [Value.valid, hmem]
  simp only [MemoryAir.Prim.eval, MemoryAir.Prim.transition, ref_eval_local hget hval,
    Memory.unwrapError, bind, Except.bind]
  rfl

private theorem eval_wrapScalarError_err {args : List Value} {env : MemoryAir.Env} {s : State}
    {id : Nat} {sty : Scalar.Ty} {errs : List String} {name : String}
    (hget : env id = some (.errorValue .tag errs (some name)))
    (hmem : name ∈ errs) :
    (MemoryAir.Prim.wrapScalarError sty errs (.local id)).eval args env s =
      (.ok (.errorScalar sty errs (.inl name)), s) := by
  have hval : (Value.errorValue .tag errs (some name)).valid = true := by
    simp [Value.valid, hmem]
  simp only [MemoryAir.Prim.eval, MemoryAir.Prim.transition, ref_eval_local hget hval,
    Memory.wrapScalarError, bind, Except.bind]
  simp [hmem]

private theorem eval_unwrapError_unit {args : List Value} {env : MemoryAir.Env} {s : State} {id : Nat}
    (hget : env id = some okUnit) :
    (MemoryAir.Prim.unwrapError true (.local id)).eval args env s = (.ok (.scalar .unit), s) := by
  simp only [MemoryAir.Prim.eval, MemoryAir.Prim.transition, MemoryAir.Ref.eval,
    hget, okUnit, Value.valid, Memory.unwrapError, bind, Except.bind]
  rfl

private theorem eval_testError_result_ok {args : List Value} {env : MemoryAir.Env} {s : State} {id : Nat}
    (hget : env id = some okUnit) :
    (MemoryAir.Prim.testError false (.local id)).eval args env s = (.ok (.scalar (.bool false)), s) := by
  simp only [MemoryAir.Prim.eval, MemoryAir.Prim.transition, MemoryAir.Ref.eval,
    hget, okUnit, Value.valid, Memory.testError, bind, Except.bind]
  rfl

private theorem eval_testError_result_err {args : List Value} {env : MemoryAir.Env} {s : State} {id : Nat}
    {name : String}
    (hget : env id = some (.errorValue .result protoErrors (some name)))
    (hmem : protoErrors.contains name = true) :
    (MemoryAir.Prim.testError false (.local id)).eval args env s = (.ok (.scalar (.bool true)), s) := by
  simp only [MemoryAir.Prim.eval, MemoryAir.Prim.transition, MemoryAir.Ref.eval,
    hget, Value.valid, hmem, ↓reduceIte, Memory.testError, bind, Except.bind]
  rfl

private theorem eval_unwrapError_result_err {args : List Value} {env : MemoryAir.Env} {s : State} {id : Nat}
    {name : String}
    (hget : env id = some (.errorValue .result protoErrors (some name)))
    (hmem : protoErrors.contains name = true) :
    (MemoryAir.Prim.unwrapError false (.local id)).eval args env s =
      (.ok (.errorValue .tag protoErrors (some name)), s) := by
  simp only [MemoryAir.Prim.eval, MemoryAir.Prim.transition, MemoryAir.Ref.eval,
    hget, Value.valid, hmem, ↓reduceIte, Memory.unwrapError, bind, Except.bind]
  rfl

private theorem slice_hasType {addr : Address} {len : Nat} (hlen : len < addressLimit) :
    (Value.slice (.slice false byte) addr len).hasType (.slice false byte) = true := by
  simp only [Value.hasType, Value.type, Value.valid, decide_eq_true_eq, Bool.and_eq_true]
  exact ⟨trivial, hlen⟩

private theorem ptr_u8_many_hasType (addr : Address) :
    (Value.pointer (.pointer false true byte) addr).hasType (.pointer false true byte) = true :=
  rfl

private theorem slice_store_ok {s : State} {id : Nat} {val : Value}
    (hvalid : s.valid = true) (hroot : RootWritable s (.slice false byte) id)
    (hty : val.hasType (.slice false byte) = true) :
    ∃ s', store s (slicePtrVal id) val = .ok s' :=
  RootWritable.store_ok hvalid hroot rfl (by decide) hty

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

private theorem store_slice_preserves_decoder {s s' : State} {decId outId : Nat}
    {view : ByteArray.View} {bytes : Nat → BitVec 8} {pos : Nat} {val : Value}
    (dec : DecoderState s decId view bytes pos)
    (hneDec : outId ≠ decId) (hneView : outId ≠ view.address.allocation)
    (hstore : store s (slicePtrVal outId) val = .ok s') :
    DecoderState s' decId view bytes pos := by
  have ⟨hval, _, hother⟩ := store_other_lookup dec.valid hstore
  have hroot : RootWritable s' decoderType decId := by
    obtain ⟨cell, hfound, hty, hperm⟩ := dec.root
    exact ⟨cell, (hother decId hneDec.symm).trans hfound, hty, hperm⟩
  have hreg : ByteArray.Region s' view false := by
    obtain ⟨lay, cell, hfound, rest⟩ := dec.region
    exact ⟨lay, cell, (hother view.address.allocation hneView.symm).trans hfound, rest⟩
  have hcont : ByteArray.Represents s' view bytes := by
    intro idx hidx
    exact load_of_lookup_eq dec.valid hval (hother view.address.allocation hneView.symm) (dec.contents idx hidx)
  have hdata : load s' (.pointer (.pointer true false (.slice false byte)) ⟨decId, 0⟩) =
      .ok (view.slice false) :=
    load_of_lookup_eq dec.valid hval (hother decId hneDec.symm) dec.dataLoad
  have hlen : load s' (.pointer (.pointer true false usize) ⟨decId, 8⟩) =
      .ok (sizeVal view.length) :=
    load_of_lookup_eq dec.valid hval (hother decId hneDec.symm) dec.lenLoad
  have hpos : load s' (.pointer (.pointer true false usize) ⟨decId, 16⟩) =
      .ok (sizeVal pos) :=
    load_of_lookup_eq dec.valid hval (hother decId hneDec.symm) dec.posLoad
  exact ⟨hval, hroot, hreg, hcont, dec.disjoint, dec.posBound, hdata, hlen, hpos⟩

private theorem rootWritable_of_decoderStep {decId id : Nat} {ty : Ty} {before after : State}
    (hr : RootWritable before ty id) (hstep : DecoderStep decId before after)
    (hne : id ≠ decId) (hlt : id < before.nextId) :
    RootWritable after ty id := by
  obtain ⟨cell, hfound, hty, hperm⟩ := hr
  exact ⟨cell, (hstep.other id hne hlt).trans hfound, hty, hperm⟩

def compactSpanPost (before : State) (decId outId : Nat) (view : ByteArray.View)
    (bytes : Nat → BitVec 8) (pos : Nat) : Value → State → Prop :=
  fun result after =>
    (match compactSpanSpec bytes view.length pos with
     | .okNull endPos =>
       result = okU8 0 ∧ DecoderState after decId view bytes endPos
     | .okSlice start len endPos =>
       result = okU8 1 ∧ DecoderState after decId view bytes endPos ∧
       load after (slicePtrVal outId) = .ok (.slice (.slice false byte) (view.at start) len)
     | .truncated endPos =>
       result = errU8Truncated ∧ DecoderState after decId view bytes endPos
     | .overflow endPos =>
       result = errU8Overflow ∧ DecoderState after decId view bytes endPos) ∧
    DecoderOutStep decId outId before after

private theorem compactSpan_slice_body {ctx : VC.Context} {env : MemoryAir.Env}
    {post : VC.Post} {errors : Exceptions} {s2 : State}
    {decId outId allocId pos1 len : Nat} {view : ByteArray.View} {bytes : Nat → BitVec 8}
    (hdec2 : DecoderState s2 decId view bytes (pos1 + len))
    (hend2 : ViewEndInAddressSpace s2 view)
    (hout2 : RootWritable s2 (.slice false byte) outId)
    (hneDec : outId ≠ decId) (hneView : outId ≠ view.address.allocation)
    (hle : pos1 ≤ view.length) (hlen_le : len ≤ view.length - pos1)
    (hget1 : env 1 = some (slicePtrVal outId))
    (hget4 : env 4 = some (.pointer (.pointer false false (.pointer true false decoderType)) ⟨allocId, 0⟩))
    (hget19 : env 19 = some (sizeVal len))
    (hget28 : env 28 = some (sizeVal pos1))
    (hload4_s2 : load s2 (.pointer (.pointer false false (.pointer true false decoderType)) ⟨allocId, 0⟩) =
      .ok (decoderPtr decId))
    (hret : ∀ s3,
      DecoderState s3 decId view bytes (pos1 + len) →
      load s3 (slicePtrVal outId) = .ok (.slice (.slice false byte) (view.at pos1) len) →
      s3.nextId = s2.nextId →
      (∀ id, id ≠ outId → s3.heap.lookup id = s2.heap.lookup id) →
      post (.returned (okU8 1)) s3) :
    wp (VC.Action.code ctx
      (.bind 34 (.pointer true false decoderType) (.memory (.load (.local 4))) <|
       .bind 35 (.pointer true false (.slice false byte)) (.memory (.fieldPointer (.local 34) 0)) <|
       .bind 36 (.slice false byte) (.memory (.load (.local 35))) <|
       .bind 37 (.pointer false true byte) (.memory (.slicePtr (.local 36))) <|
       .bind 38 (.pointer false true byte) (.memory (.offsetPointer false (.local 37) (.local 28))) <|
       .bind 39 usize (.memory (.scalar (.arithmetic .add .unchecked (.local 28) (.local 19)))) <|
       .bind 43 (.scalar .unit) (.memory (.checkBounds (.local 28) (.local 39) (.slice (.local 36)))) <|
       .bind 40 (.slice false byte) (.memory (.slice (.slice false byte) (.local 38) (.local 19))) <|
       .bind 41 (.scalar .unit) (.memory (.store (.local 1) (.local 40))) <|
       (.ret (.constant (.errorScalar (.int false 8) protoErrors (.inr (.int false 8 1)))))) env)
      post errors s2 := by
  have hvlen : view.length < addressLimit := hdec2.lenBound
  have hpos1_lt : pos1 < 2 ^ 64 := lt_two_pow_64_of_le_addressLimit hle hvlen
  have hlen_lt : len < 2 ^ 64 := lt_two_pow_64_of_le_addressLimit (Nat.le_trans hlen_le (Nat.sub_le _ _)) hvlen
  have hsum_lim : pos1 + len < addressLimit := Nat.lt_of_le_of_lt (by omega : pos1 + len ≤ view.length) hvlen
  have hsum_lt : pos1 + len < 2 ^ 64 := hsum_lim
  apply step_bind_memory (v := decoderPtr decId) (s' := s2)
  · exact eval_load (by simp [hget4]) rfl hload4_s2
  · rfl
  apply step_bind_memory (v := .pointer (.pointer true false (.slice false byte)) ⟨decId, 0⟩) (s' := s2)
  · simp [MemoryAir.Prim.eval, MemoryAir.Prim.transition, MemoryAir.Ref.eval, Control.Env.set,
      Value.valid, decoder_field_data s2 decId hdec2.valid hdec2.root, bind, Except.bind]
  · rfl
  apply step_bind_memory (v := view.slice false) (s' := s2)
  · exact eval_load (by simp [Control.Env.set]) rfl hdec2.dataLoad
  · exact slice_hasType hvlen
  apply step_bind_memory (v := .pointer (.pointer false true byte) view.address) (s' := s2)
  · exact eval_slicePtr (by simp [Control.Env.set]) hvlen
  · exact ptr_u8_many_hasType _
  apply step_bind_memory (v := .pointer (.pointer false true byte) (view.at pos1)) (s' := s2)
  · exact eval_offsetPointer_le hdec2.valid hdec2.region hend2
      (by simp [Control.Env.set]) (by simp [Control.Env.set, hget28]) hle
  · exact ptr_u8_many_hasType _
  generalize hp39 : (MemoryAir.Prim.scalar (.arithmetic .add .unchecked (.local 28) (.local 19))) = p39
  apply step_bind_memory (v := sizeVal (pos1 + len)) (s' := s2)
  · subst hp39
    exact eval_add_unchecked_locals (by simp [Control.Env.set, hget28]) (by simp [Control.Env.set, hget19])
      hpos1_lt hlen_lt hsum_lt
  · exact uint_hasType hsum_lt
  apply step_bind_memory (v := .scalar .unit) (s' := s2)
  · exact eval_checkBounds_slice (start := pos1) (finish := pos1 + len)
      (by simp [Control.Env.set, hget28]) (by simp [Control.Env.set])
      (by simp [Control.Env.set]) hvlen (by omega) (by omega)
  · rfl
  apply step_bind_memory (v := .slice (.slice false byte) (view.at pos1) len) (s' := s2)
  · exact eval_makeSlice_sub hdec2.valid hdec2.region hend2
      (by simp [Control.Env.set]) (by simp [Control.Env.set, hget19]) (by omega)
  · exact slice_hasType (by omega)
  have ⟨s3, hstoreSlice⟩ := slice_store_ok hdec2.valid hout2
    (slice_hasType (addr := view.at pos1) (len := len) (by omega))
  have hloadOut3 : load s3 (slicePtrVal outId) = .ok (.slice (.slice false byte) (view.at pos1) len) :=
    load_after_store s2 (slicePtrVal outId) _ s3 hstoreSlice
  have ⟨_, hnid23, hother23⟩ := store_other_lookup hdec2.valid hstoreSlice
  have hdec3 : DecoderState s3 decId view bytes (pos1 + len) :=
    store_slice_preserves_decoder hdec2 hneDec hneView hstoreSlice
  generalize hp41 : (MemoryAir.Prim.store (.local 1) (.local 40)) = p41
  apply step_bind_memory (v := .scalar .unit) (s' := s3)
  · subst hp41
    exact eval_store (by simp [Control.Env.set, hget1]) (by simp) rfl
      (by simp [Value.valid]; omega) hstoreSlice
  · rfl
  apply step_ret (v := okU8 1)
  · rfl
  · exact hret s3 hdec3 hloadOut3 hnid23 hother23

private theorem compactSpan_store_body {ctx : VC.Context} {env : MemoryAir.Env}
    {post : VC.Post} {errors : Exceptions} {s1 : State}
    {decId outId allocId pos1 len : Nat} {view : ByteArray.View} {bytes : Nat → BitVec 8}
    (hdec : DecoderState s1 decId view bytes pos1)
    (hend : ViewEndInAddressSpace s1 view)
    (hout : RootWritable s1 (.slice false byte) outId)
    (hneDec : outId ≠ decId) (hneView : outId ≠ view.address.allocation)
    (hle : pos1 ≤ view.length) (hlen_le : len ≤ view.length - pos1)
    (hget1 : env 1 = some (slicePtrVal outId))
    (hget4 : env 4 = some (.pointer (.pointer false false (.pointer true false decoderType)) ⟨allocId, 0⟩))
    (hget19 : env 19 = some (sizeVal len))
    (hget21 : env 21 = some okUnit)
    (hload4 : load s1 (.pointer (.pointer false false (.pointer true false decoderType)) ⟨allocId, 0⟩) =
      .ok (decoderPtr decId))
    (halloc_ne_dec : allocId ≠ decId)
    (hret : ∀ s3,
      DecoderState s3 decId view bytes (pos1 + len) →
      load s3 (slicePtrVal outId) = .ok (.slice (.slice false byte) (view.at pos1) len) →
      s3.nextId = s1.nextId →
      (∀ id, id ≠ decId → id ≠ outId → s3.heap.lookup id = s1.heap.lookup id) →
      post (.returned (okU8 1)) s3) :
    wp (VC.Action.code ctx
      (.bind 25 (.scalar .unit) (.memory (.unwrapError true (.local 21))) <|
        .bind 26 (.pointer true false decoderType) (.memory (.load (.local 4))) <|
        .bind 27 (.pointer true false usize) (.memory (.fieldPointer (.local 26) 16)) <|
        .bind 28 usize (.memory (.load (.local 27))) <|
        .bind 29 (.pointer true false decoderType) (.memory (.load (.local 4))) <|
        .bind 30 (.pointer true false usize) (.memory (.fieldPointer (.local 29) 16)) <|
        .bind 31 usize (.memory (.load (.local 30))) <|
        .bind 32 usize (.memory (.scalar (.arithmetic .add .unchecked (.local 31) (.local 19)))) <|
        .bind 33 (.scalar .unit) (.memory (.store (.local 30) (.local 32))) <|
        .bind 34 (.pointer true false decoderType) (.memory (.load (.local 4))) <|
        .bind 35 (.pointer true false (.slice false byte)) (.memory (.fieldPointer (.local 34) 0)) <|
        .bind 36 (.slice false byte) (.memory (.load (.local 35))) <|
        .bind 37 (.pointer false true byte) (.memory (.slicePtr (.local 36))) <|
        .bind 38 (.pointer false true byte) (.memory (.offsetPointer false (.local 37) (.local 28))) <|
        .bind 39 usize (.memory (.scalar (.arithmetic .add .unchecked (.local 28) (.local 19)))) <|
        .bind 43 (.scalar .unit) (.memory (.checkBounds (.local 28) (.local 39) (.slice (.local 36)))) <|
        .bind 40 (.slice false byte) (.memory (.slice (.slice false byte) (.local 38) (.local 19))) <|
        .bind 41 (.scalar .unit) (.memory (.store (.local 1) (.local 40))) <|
        .ret (.constant (.errorScalar (.int false 8) protoErrors (.inr (.int false 8 1))))) env)
      post errors s1 := by
  have hvlen := hdec.lenBound
  have hpos1_lt : pos1 < 2 ^ 64 := lt_two_pow_64_of_le_addressLimit hle hvlen
  have hlen_lt : len < 2 ^ 64 := lt_two_pow_64_of_le_addressLimit (by omega) hvlen
  have hsum_lt : pos1 + len < 2 ^ 64 := lt_two_pow_64_of_le_addressLimit (by omega) hvlen
  have hsum_lim : pos1 + len < addressLimit := by omega
  apply step_bind_memory (v := .scalar .unit) (s' := s1)
  · exact eval_unwrapError_unit hget21
  · rfl
  apply step_bind_memory (v := decoderPtr decId) (s' := s1)
  · exact eval_load (by simp [Control.Env.set, hget4]) rfl hload4
  · rfl
  apply step_bind_memory (v := .pointer (.pointer true false usize) ⟨decId, 16⟩) (s' := s1)
  · simp [MemoryAir.Prim.eval, MemoryAir.Prim.transition, MemoryAir.Ref.eval, Control.Env.set,
      Value.valid, decoder_field_pos s1 decId hdec.valid hdec.root, bind, Except.bind]
  · rfl
  apply step_bind_memory (v := sizeVal pos1) (s' := s1)
  · exact eval_load (by simp [Control.Env.set]) rfl hdec.posLoad
  · exact uint_hasType hpos1_lt
  apply step_bind_memory (v := decoderPtr decId) (s' := s1)
  · exact eval_load (by simp [Control.Env.set, hget4]) rfl hload4
  · rfl
  apply step_bind_memory (v := .pointer (.pointer true false usize) ⟨decId, 16⟩) (s' := s1)
  · simp [MemoryAir.Prim.eval, MemoryAir.Prim.transition, MemoryAir.Ref.eval, Control.Env.set,
      Value.valid, decoder_field_pos s1 decId hdec.valid hdec.root, bind, Except.bind]
  · rfl
  apply step_bind_memory (v := sizeVal pos1) (s' := s1)
  · exact eval_load (by simp [Control.Env.set]) rfl hdec.posLoad
  · exact uint_hasType hpos1_lt
  generalize hp32 : (MemoryAir.Prim.scalar (.arithmetic .add .unchecked (.local 31) (.local 19))) = p32
  apply step_bind_memory (v := sizeVal (pos1 + len)) (s' := s1)
  · subst hp32
    exact eval_add_unchecked_locals (by simp [Control.Env.set]) (by simp [Control.Env.set, hget19])
      hpos1_lt hlen_lt hsum_lt
  · exact uint_hasType hsum_lt
  have ⟨s2, hstorePos⟩ := pos_store_ok hdec hsum_lim
  have hdec2 : DecoderState s2 decId view bytes (pos1 + len) :=
    hdec.with_pos hsum_lim hstorePos
  have ⟨hval2, hnid12, hother12⟩ := store_other_lookup hdec.valid hstorePos
  have hend2 : ViewEndInAddressSpace s2 view :=
    hend.of_lookup (hother12 view.address.allocation hdec.disjoint.symm)
  generalize hp33 : (MemoryAir.Prim.store (.local 30) (.local 32)) = p33
  apply step_bind_memory (v := .scalar .unit) (s' := s2)
  · subst hp33
    exact eval_store (by simp [Control.Env.set]) (by simp) rfl
      (uint_valid hsum_lt) hstorePos
  · rfl
  have hload4_s2 : load s2 (.pointer (.pointer false false (.pointer true false decoderType)) ⟨allocId, 0⟩) =
      .ok (decoderPtr decId) :=
    load_of_lookup_eq hdec.valid hval2 (hother12 allocId halloc_ne_dec) hload4
  have hout2 : RootWritable s2 (.slice false byte) outId := by
    obtain ⟨cell, hfound, hty, hperm⟩ := hout
    exact ⟨cell, (hother12 outId hneDec).trans hfound, hty, hperm⟩
  exact compactSpan_slice_body hdec2 hend2 hout2 hneDec hneView hle hlen_le
    (by simp [Control.Env.set, hget1]) (by simp [Control.Env.set, hget4])
    (by simp [Control.Env.set, hget19]) (by simp [Control.Env.set]) hload4_s2
    (fun s3 hdec3 hloadOut3 hnid23 hother23 =>
      hret s3 hdec3 hloadOut3 (hnid23.trans hnid12)
        (fun id hne1 hne2 => (hother23 id hne2).trans (hother12 id hne1)))

private theorem step_bind_call {ctx : VC.Context} {id : Nat} {ty : Ty} {callee : Nat}
    {argRefs : List MemoryAir.Ref} {argVals : List Value}
    {next : MemoryCallMachine.Code} {env : MemoryAir.Env} {post : VC.Post} {errors : Exceptions}
    {s : State}
    (heval : argRefs.mapM (fun ref => ref.eval env) = .ok argVals)
    (hcall : wp (invoke ctx.program callee argVals ctx.resources)
      (fun res s' => (res.hasType ty = true → wp (VC.Action.code ctx next (env.set id res)) post errors s') ∧
                     (res.hasType ty ≠ true → errors .malformed s'))
      errors s) :
    wp (VC.Action.code ctx (.bind id ty (.call callee argRefs) next) env) post errors s := by
  apply (VC.bind_spec ctx id ty (.call callee argRefs) next env post errors).le_wp s
  rw [VC.wp_effect]
  simp only [VC.effect, heval, meet_prop_eq_and, himp_prop_eq_imp, ofProp_prop_eq]
  exact hcall

private theorem invoke_wp_mono {program : Program} {callee : Nat} {args : List Value}
    {resources : ResourcePolicy} {post post' : MemoryCallMachine.Postcondition}
    {errors errors' : Exceptions} {s : State}
    (h : wp (invoke program callee args resources) post errors s)
    (hp : ∀ v s', post v s' → post' v s')
    (he : ∀ f s', errors f s' → errors' f s') :
    wp (invoke program callee args resources) post' errors' s :=
  fun fuel => MemoryCallMachine.Observes.mono _ _ _ _ hp he _ (h fuel)

private theorem generalize_code_env {ctx : VC.Context} {body : MemoryCallMachine.Code}
    {env : MemoryAir.Env} {post : VC.Post} {errors : Exceptions} {s : State}
    (h : ∀ env', env' = env → wp (VC.Action.code ctx body env') post errors s) :
    wp (VC.Action.code ctx body env) post errors s :=
  h env rfl

private theorem compactSpan_need_body {ctx : VC.Context} {env : MemoryAir.Env}
    {post : VC.Post} {errors : Exceptions} {state after : State}
    {decId outId pos1 len : Nat} {view : ByteArray.View} {bytes : Nat → BitVec 8}
    (hprog : ctx.program = Generated.functions)
    (hpol : ctx.resources = .history)
    (hdec1 : DecoderState after decId view bytes pos1)
    (hend_after : ViewEndInAddressSpace after view)
    (hout : RootWritable state (.slice false byte) outId)
    (hneDec : outId ≠ decId) (hneView : outId ≠ view.address.allocation)
    (decOlder : decId < state.nextId) (outOlder : outId < state.nextId)
    (hstepAll : DecoderStep decId state after)
    (hload4_after : load after (.pointer (.pointer false false (.pointer true false decoderType))
        ⟨state.nextId, 0⟩) = .ok (decoderPtr decId))
    (hget1 : env 1 = some (slicePtrVal outId))
    (hget4 : env 4 = some (.pointer (.pointer false false (.pointer true false decoderType)) ⟨state.nextId, 0⟩))
    (hget19 : env 19 = some (sizeVal len))
    (hget20 : env 20 = some (decoderPtr decId))
    (hlen_lt : len < 2 ^ 64)
    (hretSlice : pos1 ≤ view.length → len ≤ view.length - pos1 →
      ∀ s5, DecoderState s5 decId view bytes (pos1 + len) →
        load s5 (slicePtrVal outId) = .ok (.slice (.slice false byte) (view.at pos1) len) →
        state.nextId ≤ s5.nextId →
        (∀ id, id ≠ decId → id ≠ outId → id < state.nextId → s5.heap.lookup id = state.heap.lookup id) →
        post (.returned (okU8 1)) s5)
    (hretTrunc : ¬(pos1 ≤ view.length ∧ len ≤ view.length - pos1) →
      ∀ s4, DecoderState s4 decId view bytes pos1 →
        DecoderStep decId state s4 →
        post (.returned errU8Truncated) s4)
    (hneedFault : ∀ s4, errors .outOfMemory s4) :
    wp (VC.Action.code ctx
      (.bind 21 (.errorValue .result protoErrors) (.call Generated.FunctionId.fn_need [(.local 20), (.local 19)]) <|
       .bind 112 (.scalar .bool) (.memory (.testError false (.local 21))) <|
       .branch (.local 112)
         (.bind 22 (.errorValue .tag protoErrors) (.memory (.unwrapError false (.local 21))) <|
          .bind 23 (.errorScalar (.int false 8) protoErrors) (.memory (.wrapScalarError (.int false 8) protoErrors (.local 22))) <|
          (.ret (.local 23)))
         (.bind 25 (.scalar .unit) (.memory (.unwrapError true (.local 21))) <|
          .bind 26 (.pointer true false decoderType) (.memory (.load (.local 4))) <|
          .bind 27 (.pointer true false usize) (.memory (.fieldPointer (.local 26) 16)) <|
          .bind 28 usize (.memory (.load (.local 27))) <|
          .bind 29 (.pointer true false decoderType) (.memory (.load (.local 4))) <|
          .bind 30 (.pointer true false usize) (.memory (.fieldPointer (.local 29) 16)) <|
          .bind 31 usize (.memory (.load (.local 30))) <|
          .bind 32 usize (.memory (.scalar (.arithmetic .add .unchecked (.local 31) (.local 19)))) <|
          .bind 33 (.scalar .unit) (.memory (.store (.local 30) (.local 32))) <|
          .bind 34 (.pointer true false decoderType) (.memory (.load (.local 4))) <|
          .bind 35 (.pointer true false (.slice false byte)) (.memory (.fieldPointer (.local 34) 0)) <|
          .bind 36 (.slice false byte) (.memory (.load (.local 35))) <|
          .bind 37 (.pointer false true byte) (.memory (.slicePtr (.local 36))) <|
          .bind 38 (.pointer false true byte) (.memory (.offsetPointer false (.local 37) (.local 28))) <|
          .bind 39 usize (.memory (.scalar (.arithmetic .add .unchecked (.local 28) (.local 19)))) <|
          .bind 43 (.scalar .unit) (.memory (.checkBounds (.local 28) (.local 39) (.slice (.local 36)))) <|
          .bind 40 (.slice false byte) (.memory (.slice (.slice false byte) (.local 38) (.local 19))) <|
          .bind 41 (.scalar .unit) (.memory (.store (.local 1) (.local 40))) <|
          (.ret (.constant (.errorScalar (.int false 8) protoErrors (.inr (.int false 8 1))))))) env)
      post errors after := by
  have hlen_lim : len < addressLimit := hlen_lt
  apply (VC.bind_spec ctx 21 (.errorValue .result protoErrors)
    (.call Generated.FunctionId.fn_need [(.local 20), (.local 19)]) _ env post errors).le_wp after
  rw [VC.wp_effect]
  have hargs : [MemoryAir.Ref.local 20, MemoryAir.Ref.local 19].mapM (fun ref => ref.eval env) =
      .ok [decoderPtr decId, sizeVal len] := by
    have hv20 : MemoryAir.Ref.eval (.local 20) env = .ok (decoderPtr decId) :=
      ref_eval_local hget20 rfl
    have hv19 : MemoryAir.Ref.eval (.local 19) env = .ok (sizeVal len) :=
      ref_eval_local hget19 (uint_valid hlen_lt)
    simp only [List.mapM_cons, List.mapM_nil, hv20, hv19, bind, Except.bind, pure, Except.pure]
  simp only [VC.effect, hargs, meet_prop_eq_and, himp_prop_eq_imp, ofProp_prop_eq]
  rw [hprog, hpol]
  have hneedWp := (need_checked after decId view bytes pos1 len hdec1 hlen_lim).le_wp after rfl
  refine invoke_wp_mono hneedWp ?_ ?_
  · intro res2 s4 hneed
    obtain ⟨hres2, hval4, hnid34, hheap34⟩ := hneed
    have hdec4 : DecoderState s4 decId view bytes pos1 :=
      hdec1.of_heap_eq hval4 hheap34
    have hstepAll4 : DecoderStep decId state s4 :=
      ⟨hval4, Nat.le_trans hstepAll.nextId hnid34,
        fun id hne hlt => by rw [hheap34]; exact hstepAll.other id hne hlt⟩
    have hout4 : RootWritable s4 (.slice false byte) outId :=
      rootWritable_of_decoderStep hout hstepAll4 hneDec outOlder
    have hend4 : ViewEndInAddressSpace s4 view :=
      hend_after.of_lookup (by rw [hheap34])
    have hload4_s4 : load s4 (.pointer (.pointer false false (.pointer true false decoderType))
        ⟨state.nextId, 0⟩) = .ok (decoderPtr decId) :=
      load_of_heap_eq hval4 hheap34 hload4_after
    constructor
    · intro _
      by_cases hok : pos1 ≤ view.length ∧ len ≤ view.length - pos1
      · simp only [hok] at hres2
        subst hres2
        apply step_bind_memory (v := .scalar (.bool false)) (s' := s4)
        · exact eval_testError_result_ok (by simp [Control.Env.set])
        · decide
        apply step_branch_false
        · exact ref_eval_local (by simp [Control.Env.set]) (by decide)
        exact compactSpan_store_body hdec4 hend4 hout4 hneDec hneView hok.1 hok.2
          (by simp [Control.Env.set, hget1]) (by simp [Control.Env.set, hget4])
          (by simp [Control.Env.set, hget19]) (by simp [Control.Env.set])
          hload4_s4 (by omega)
          (fun s5 hdec5 hloadOut5 hnid45 hother45 =>
            hretSlice hok.1 hok.2 s5 hdec5 hloadOut5
              (by have := hstepAll4.nextId; omega)
              (fun id hne1 hne2 hlt => (hother45 id hne1 hne2).trans (hstepAll4.other id hne1 hlt)))
      · simp only [hok, ↓reduceIte] at hres2
        subst hres2
        apply step_bind_memory (v := .scalar (.bool true)) (s' := s4)
        · exact eval_testError_result_err (name := "Truncated") (by simp [Control.Env.set, errTruncated]) (by decide)
        · decide
        apply step_branch_true
        · exact ref_eval_local (by simp [Control.Env.set]) (by decide)
        apply step_bind_memory (v := .errorValue .tag protoErrors (some "Truncated")) (s' := s4)
        · exact eval_unwrapError_result_err (by simp [Control.Env.set, errTruncated]) (by decide)
        · decide
        apply step_bind_memory (v := errU8Truncated) (s' := s4)
        · exact eval_wrapScalarError_err (by rfl) (by decide)
        · decide
        apply step_ret (v := errU8Truncated)
        · exact ref_eval_local (by rfl) (by decide)
        · exact hretTrunc hok s4 hdec4 hstepAll4
    · intro hnotty
      by_cases hok : pos1 ≤ view.length ∧ len ≤ view.length - pos1
      · simp [hok] at hres2; subst hres2; simp [Value.hasType, Value.type, Value.valid] at hnotty
      · simp [hok] at hres2; subst hres2; simp [Value.hasType, Value.type, Value.valid, protoErrors] at hnotty
  · intro fault s4 hfault
    subst hfault
    exact hneedFault s4

private theorem compactSpan_after_uvarint {ctx : VC.Context} {env : MemoryAir.Env}
    {post : VC.Post} {errors : Exceptions} {state after : State}
    {decId outId pos pos1 raw : Nat} {view : ByteArray.View} {bytes : Nat → BitVec 8}
    (hprog : ctx.program = Generated.functions)
    (hpol : ctx.resources = .history)
    (hspec : uvarintSpec bytes view.length pos = .ok raw pos1)
    (hdec1 : DecoderState after decId view bytes pos1)
    (hend_after : ViewEndInAddressSpace after view)
    (hout : RootWritable state (.slice false byte) outId)
    (hneDec : outId ≠ decId) (hneView : outId ≠ view.address.allocation)
    (decOlder : decId < state.nextId) (outOlder : outId < state.nextId)
    (hstepAll : DecoderStep decId state after)
    (hload4_after : load after (.pointer (.pointer false false (.pointer true false decoderType))
        ⟨state.nextId, 0⟩) = .ok (decoderPtr decId))
    (hget1 : env 1 = some (slicePtrVal outId))
    (hget4 : env 4 = some (.pointer (.pointer false false (.pointer true false decoderType)) ⟨state.nextId, 0⟩))
    (hget10 : env 10 = some (sizeVal raw))
    (hraw_lt : raw < 2 ^ 64)
    (hretNull : raw = 0 → post (.returned (okU8 0)) after)
    (hretSlice : ∀ len, raw ≠ 0 → raw - 1 = len → pos1 ≤ view.length → len ≤ view.length - pos1 →
      ∀ s5, DecoderState s5 decId view bytes (pos1 + len) →
        load s5 (slicePtrVal outId) = .ok (.slice (.slice false byte) (view.at pos1) len) →
        state.nextId ≤ s5.nextId →
        (∀ id, id ≠ decId → id ≠ outId → id < state.nextId → s5.heap.lookup id = state.heap.lookup id) →
        post (.returned (okU8 1)) s5)
    (hretTrunc : ∀ len, raw ≠ 0 → raw - 1 = len → ¬(pos1 ≤ view.length ∧ len ≤ view.length - pos1) →
      ∀ s4, DecoderState s4 decId view bytes pos1 →
        DecoderStep decId state s4 →
        post (.returned errU8Truncated) s4)
    (hneedFault : ∀ s4, errors .outOfMemory s4) :
    wp (VC.Action.code ctx
      (.block 11 (.scalar .unit)
        (.bind 12 (.scalar .bool) (.memory (.scalar (.comparison .eq (.local 10) (.constant (.int false 64 0))))) <|
         .branch (.local 12)
           (.ret (.constant (.errorScalar (.int false 8) protoErrors (.inr (.int false 8 0)))))
           (.jump 11 (.constant (.scalar .unit)))) <|
       .bind 16 usize (.memory (.scalar (.arithmetic .sub .unchecked (.local 10) (.constant (.int false 64 1))))) <|
       .bind 19 usize (.memory (.scalar (.cast .unchecked (.int false 64) (.local 16)))) <|
       .bind 20 (.pointer true false decoderType) (.memory (.load (.local 4))) <|
       .bind 21 (.errorValue .result protoErrors) (.call Generated.FunctionId.fn_need [(.local 20), (.local 19)]) <|
       .bind 112 (.scalar .bool) (.memory (.testError false (.local 21))) <|
       .branch (.local 112)
         (.bind 22 (.errorValue .tag protoErrors) (.memory (.unwrapError false (.local 21))) <|
          .bind 23 (.errorScalar (.int false 8) protoErrors) (.memory (.wrapScalarError (.int false 8) protoErrors (.local 22))) <|
          (.ret (.local 23)))
         (.bind 25 (.scalar .unit) (.memory (.unwrapError true (.local 21))) <|
          .bind 26 (.pointer true false decoderType) (.memory (.load (.local 4))) <|
          .bind 27 (.pointer true false usize) (.memory (.fieldPointer (.local 26) 16)) <|
          .bind 28 usize (.memory (.load (.local 27))) <|
          .bind 29 (.pointer true false decoderType) (.memory (.load (.local 4))) <|
          .bind 30 (.pointer true false usize) (.memory (.fieldPointer (.local 29) 16)) <|
          .bind 31 usize (.memory (.load (.local 30))) <|
          .bind 32 usize (.memory (.scalar (.arithmetic .add .unchecked (.local 31) (.local 19)))) <|
          .bind 33 (.scalar .unit) (.memory (.store (.local 30) (.local 32))) <|
          .bind 34 (.pointer true false decoderType) (.memory (.load (.local 4))) <|
          .bind 35 (.pointer true false (.slice false byte)) (.memory (.fieldPointer (.local 34) 0)) <|
          .bind 36 (.slice false byte) (.memory (.load (.local 35))) <|
          .bind 37 (.pointer false true byte) (.memory (.slicePtr (.local 36))) <|
          .bind 38 (.pointer false true byte) (.memory (.offsetPointer false (.local 37) (.local 28))) <|
          .bind 39 usize (.memory (.scalar (.arithmetic .add .unchecked (.local 28) (.local 19)))) <|
          .bind 43 (.scalar .unit) (.memory (.checkBounds (.local 28) (.local 39) (.slice (.local 36)))) <|
          .bind 40 (.slice false byte) (.memory (.slice (.slice false byte) (.local 38) (.local 19))) <|
          .bind 41 (.scalar .unit) (.memory (.store (.local 1) (.local 40))) <|
          (.ret (.constant (.errorScalar (.int false 8) protoErrors (.inr (.int false 8 1))))))) env)
      post errors after := by
  apply step_block
  generalize hp12 : (MemoryAir.Prim.scalar (.comparison .eq (.local 10) (.constant (.int false 64 0)))) = p12
  by_cases hraw0 : raw = 0
  · subst hraw0
    apply step_bind_memory (v := .scalar (.bool true)) (s' := after)
    · subst hp12
      exact eval_scalar_cmp_eq_const hget10 (by decide) (by decide)
    · decide
    apply step_branch_true
    · exact ref_eval_local (by simp [Control.Env.set]) (by decide)
    apply step_ret (v := okU8 0)
    · rfl
    · exact finish_return_block (hretNull rfl)
  · apply step_bind_memory (v := .scalar (.bool false)) (s' := after)
    · subst hp12
      simpa [beq_iff_eq, hraw0] using
        eval_scalar_cmp_eq_const (w := 64) (x := raw) (c := 0) hget10 hraw_lt (by decide)
    · decide
    apply step_branch_false
    · exact ref_eval_local (by simp [Control.Env.set]) (by decide)
    apply step_jump (v := .scalar .unit)
    · rfl
    · apply finish_jump_block (by decide)
      apply generalize_code_env
      intro env11 henv11
      have hget1_11 : env11 1 = some (slicePtrVal outId) := by subst henv11; simp [Control.Env.set, hget1]
      have hget4_11 : env11 4 = some (.pointer (.pointer false false (.pointer true false decoderType)) ⟨state.nextId, 0⟩) := by
        subst henv11; simp [Control.Env.set, hget4]
      have hget10_11 : env11 10 = some (sizeVal raw) := by subst henv11; simp [Control.Env.set, hget10]
      generalize hlen_eq : raw - 1 = len
      have hlen_lt : len < 2 ^ 64 := by omega
      generalize hp16 : (MemoryAir.Prim.scalar (.arithmetic .sub .unchecked (.local 10) (.constant (.int false 64 1)))) = p16
      generalize hv16 : sizeVal len = v16
      apply step_bind_memory (v := v16) (s' := after)
      · subst hv16; subst hp16; rw [← hlen_eq]
        have hev := eval_sub_unchecked_const (w := 64) (id := 10) (a := raw) (b := 1) (args := ctx.arguments)
          (env := env11) (s := after) hget10_11 hraw_lt (by decide) (by omega)
        simpa [sizeVal, Int.ofNat_sub (by omega : 1 ≤ raw)] using hev
      · subst hv16; exact uint_hasType hlen_lt
      generalize hp19 : (MemoryAir.Prim.scalar (.cast .unchecked (.int false 64) (.local 16))) = p19
      generalize hv19 : sizeVal len = v19
      apply step_bind_memory (v := v19) (s' := after)
      · subst hv19; subst hp19; subst hv16
        exact eval_scalar_cast_unchecked (w1 := 64) (w2 := 64)
          (by simp [Control.Env.set, sizeVal]) hlen_lt hlen_lt
      · subst hv19; exact uint_hasType hlen_lt
      apply step_bind_memory (v := decoderPtr decId) (s' := after)
      · exact eval_load (by simp [Control.Env.set, hget4_11]) rfl hload4_after
      · rfl
      apply generalize_code_env
      intro env20 henv20
      exact compactSpan_need_body (env := env20) hprog hpol hdec1 hend_after hout hneDec hneView decOlder outOlder
        hstepAll hload4_after
        (by subst henv20; simp [Control.Env.set, hget1_11]) (by subst henv20; simp [Control.Env.set, hget4_11])
        (by subst henv20; subst hv19; simp [Control.Env.set]) (by subst henv20; simp [Control.Env.set])
        hlen_lt
        (hretSlice len hraw0 hlen_eq) (hretTrunc len hraw0 hlen_eq) hneedFault

theorem compactSpan_checked (state : State) (decId outId : Nat) (view : ByteArray.View)
    (bytes : Nat → BitVec 8) (pos : Nat)
    (dec : DecoderState state decId view bytes pos)
    (hend : ViewEndInAddressSpace state view)
    (hout : RootWritable state (.slice false byte) outId)
    (hneDec : outId ≠ decId) (hneView : outId ≠ view.address.allocation)
    (outOlder : outId < state.nextId) :
    Triple (invoke Generated.functions Generated.FunctionId.fn_compactSpan
        [decoderPtr decId, slicePtrVal outId])
      (fun before => before = state)
      (compactSpanPost state decId outId view bytes pos)
      (fun fault _ => fault = .outOfMemory) := by
  have initialFrame := StackFrame.refl state dec.valid
  have decOlder := dec.older_dec
  have viewOlder := dec.older_view
  have lenBound := dec.lenBound
  change Triple (verify Generated.functions Generated.FunctionId.fn_compactSpan
    [decoderPtr decId, slicePtrVal outId] (fun _ _ _ => True)) _ _ _
  rw [verify_at _ _ Generated.fn_compactSpan rfl]
  dsimp only [Generated.fn_compactSpan]
  machine_vcgen
  · clear_accepts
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
        have hout_after : RootWritable after (.slice false byte) outId :=
          rootWritable_of_decoderStep hout hstepAll hneDec outOlder
        have hend_after : ViewEndInAddressSpace after view :=
          hend.of_lookup (hstepAll.other view.address.allocation dec.disjoint.symm viewOlder)
        have hload4_after : load after (.pointer (.pointer false false (.pointer true false decoderType))
            ⟨state.nextId, 0⟩) = .ok (decoderPtr decId) := by
          refine load_of_decoderStep hstep1 ?_ (by dsimp; omega) ?_ ?_
          all_goals (
            machine_normalize [usize, byte]
            air_reduce
            try (air_byte_prepare; air_record_prepare; decoder_prepare; air_reduce
                 air_byte_finish (verbose := false) [
                   → DecoderState.stack, → DecoderState.valid, → DecoderState.root,
                   Value.hasType, Value.type, Value.valid]))
        subst_vars
        cases hspec : uvarintSpec bytes view.length pos with
        | truncated pos1 =>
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
          apply step_bind_memory (v := errU8Truncated) (s' := after)
          · exact eval_wrapScalarError_err (by rfl) (by decide)
          · decide
          apply step_ret (v := errU8Truncated)
          · exact ref_eval_local (by rfl) (by decide)
          · exact finish_returned_scope (by decide) (by
              refine ⟨?_, (DecoderOutStep.of_decoderStep hstepAll).cleanup_step⟩
              simp [compactSpanSpec, hspec]
              exact hdec1.cleanup decOlder viewOlder)
        | overflow pos1 =>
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
          apply step_bind_memory (v := errU8Overflow) (s' := after)
          · exact eval_wrapScalarError_err (by rfl) (by decide)
          · decide
          apply step_ret (v := errU8Overflow)
          · exact ref_eval_local (by rfl) (by decide)
          · exact finish_returned_scope (by decide) (by
              refine ⟨?_, (DecoderOutStep.of_decoderStep hstepAll).cleanup_step⟩
              simp [compactSpanSpec, hspec]
              exact hdec1.cleanup decOlder viewOlder)
        | ok raw pos1 =>
          simp only [hspec] at hres
          rcases hres with ⟨hreq, hdec1⟩
          have hraw_lt : raw < 2 ^ 64 := by
            have hb := uvarintSpec_bounds bytes view.length pos
            simp only [hspec] at hb; exact hb.1
          apply generalize_code_env
          intro env6 henv6
          have hget1_6 : env6 1 = some (slicePtrVal outId) := by
            subst henv6; simp only [Control.Env.set]; air_reduce
          have hget6_6 : env6 6 = some (.errorScalar (.int false 64) protoErrors (.inr (.int false 64 raw))) := by
            subst henv6; simp [Control.Env.set, hreq]
          apply step_bind_memory (v := .scalar (.bool false)) (s' := after)
          · exact eval_testError_ok (sty := .int false 64) (errs := protoErrors)
              (sv := .int false 64 raw) hget6_6 rfl (uint_scalar_valid hraw_lt)
          · decide
          apply step_branch_false
          · exact ref_eval_local (by simp [Control.Env.set]) (by decide)
          generalize hv10 : sizeVal raw = v10
          apply step_bind_memory (v := v10) (s' := after)
          · subst hv10
            exact eval_unwrapError_ok (sty := .int false 64) (errs := protoErrors)
              (sv := .int false 64 raw) (by simp [Control.Env.set, hget6_6]) rfl (uint_scalar_valid hraw_lt)
          · subst hv10; exact uint_hasType hraw_lt
          apply generalize_code_env
          intro env10 henv10
          exact compactSpan_after_uvarint (env := env10) rfl rfl hspec hdec1 hend_after hout hneDec hneView decOlder outOlder
            hstepAll hload4_after
            (by subst henv10; simp [Control.Env.set, hget1_6])
            (by subst henv10; subst henv6; machine_normalize [usize, byte]; air_reduce)
            (by subst henv10; subst hv10; simp [Control.Env.set]) hraw_lt
            (fun hraw0 => finish_returned_scope (by decide) (by
              refine ⟨?_, (DecoderOutStep.of_decoderStep hstepAll).cleanup_step⟩
              simp [compactSpanSpec, hspec, hraw0]
              exact hdec1.cleanup decOlder viewOlder))
            (fun len hraw0 hlen_eq hle hlen_le s5 hdec5 hloadOut5 hnid05 hother05 => by
              have hstep05 : DecoderOutStep decId outId _ s5 :=
                ⟨hdec5.valid, hnid05, hother05⟩
              exact finish_returned_scope (by decide) (by
                refine ⟨?_, hstep05.cleanup_step⟩
                simp [compactSpanSpec, hspec, hraw0, hlen_eq, hle, hlen_le]
                refine ⟨hdec5.cleanup decOlder viewOlder, ?_⟩
                exact load_of_lookup_eq hdec5.valid
                  (cleanup_preserves_valid _ s5 hdec5.valid)
                  (cleanup_lookup_older s5 _ outId outOlder) hloadOut5))
            (fun len hraw0 hlen_eq hnotok s4 hdec4 hstepAll4 =>
              finish_returned_scope (by decide) (by
                refine ⟨?_, (DecoderOutStep.of_decoderStep hstepAll4).cleanup_step⟩
                simp [compactSpanSpec, hspec, hraw0, hlen_eq, hnotok]
                exact hdec4.cleanup decOlder viewOlder))
            (fun s4 => by
              set_option experimental.vcgen true in vcgen (errorOnMissingSpec := false)
              all_goals air_conditions
              machine_normalize
              try rfl)
      · intro hnotty
        have ⟨hres, _⟩ := hpost
        cases hspec : uvarintSpec bytes view.length pos with
        | ok val endPos =>
          simp only [hspec] at hres; rcases hres with ⟨rfl, _⟩
          have hb := uvarintSpec_bounds bytes view.length pos
          simp only [hspec] at hb
          have := okU64_hasType_nat hb.1
          simp_all
        | truncated endPos =>
          simp only [hspec] at hres; rcases hres with ⟨rfl, _⟩
          simp [Value.hasType, Value.type, Value.valid] at hnotty
        | overflow endPos =>
          simp only [hspec] at hres; rcases hres with ⟨rfl, _⟩
          simp [Value.hasType, Value.type, Value.valid] at hnotty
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
        Value.hasType, Value.type, Value.valid]))

private theorem u8_store_ok {s : State} {id : Nat} {b : Nat}
    (hvalid : s.valid = true)
    (hroot : RootWritable s byte id)
    (hb : b < 256) :
    ∃ s', store s (u8PtrVal id) (.scalar (.int false 8 b)) = .ok s' :=
  RootWritable.store_ok hvalid hroot rfl (by decide) (uint_hasType hb)

private theorem store_u8_preserves_decoder {s1 s2 : State} {decId outId : Nat}
    {view : ByteArray.View} {bytes : Nat → BitVec 8} {pos : Nat} {b : Nat}
    (dec : DecoderState s1 decId view bytes pos)
    (hneDec : outId ≠ decId) (hneView : outId ≠ view.address.allocation)
    (hstore : store s1 (u8PtrVal outId) (.scalar (.int false 8 b)) = .ok s2) :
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

def compactSpanContract (decId outId : Nat) (view : ByteArray.View)
    (bytes : Nat → BitVec 8) (pos : Nat)
    (hneDec : outId ≠ decId) (hneView : outId ≠ view.address.allocation) :
    MemoryCallMachine.Contract Generated.functions Generated.FunctionId.fn_compactSpan where
  precondition := fun args state =>
    args = [decoderPtr decId, slicePtrVal outId] ∧
    DecoderState state decId view bytes pos ∧
    ViewEndInAddressSpace state view ∧
    RootWritable state (.slice false byte) outId ∧
    outId < state.nextId
  postcondition := fun _ before result after =>
    compactSpanPost before decId outId view bytes pos result after
  exceptions := fun _ _ fault _ => fault = .outOfMemory
  checked := by
    intro args state h fuel
    obtain ⟨rfl, hdec, hend, hout, houtOlder⟩ := h
    exact sound _ _ _ _
      (compactSpan_checked state decId outId view bytes pos hdec hend hout hneDec hneView houtOlder)
      state rfl fuel

theorem compactSpan_spec (decId outId : Nat) (view : ByteArray.View)
    (bytes : Nat → BitVec 8) (pos : Nat)
    (hneDec : outId ≠ decId) (hneView : outId ≠ view.address.allocation)
    (args : List Value) (post : MemoryCallMachine.Postcondition) (errors : FaultCondition) :
    Triple (invoke Generated.functions Generated.FunctionId.fn_compactSpan args)
      (fun state => ⌜(compactSpanContract decId outId view bytes pos hneDec hneView).precondition args state⌝ ⊓
        ((⨅ result, ⨅ after, ⌜(compactSpanContract decId outId view bytes pos hneDec hneView).postcondition args state result after⌝ ⇨ post result after) ⊓
         (⨅ fault, ⨅ after, ⌜(compactSpanContract decId outId view bytes pos hneDec hneView).exceptions args state fault after⌝ ⇨ errors fault after)))
      post errors :=
  (compactSpanContract decId outId view bytes pos hneDec hneView).apply args post errors

/-- Postcondition for `decode_compact_bytes` and `decode_compact_string`. -/
def decodeCompactPost (state : State) (decId outId presentId : Nat)
    (view : ByteArray.View) (bytes : Nat → BitVec 8) (pos : Nat) :
    Value → State → Prop :=
  fun result after =>
    (match compactSpanSpec bytes view.length pos with
      | .okNull endPos =>
        result = .scalar (.bool true) ∧
        DecoderState after decId view bytes endPos ∧
        load after (u8PtrVal presentId) = .ok (.scalar (.int false 8 0))
      | .okSlice start len endPos =>
        result = .scalar (.bool true) ∧
        DecoderState after decId view bytes endPos ∧
        load after (slicePtrVal outId) = .ok (.slice (.slice false byte) (view.at start) len) ∧
        load after (u8PtrVal presentId) = .ok (.scalar (.int false 8 1))
      | .truncated endPos =>
        result = .scalar (.bool false) ∧
        DecoderState after decId view bytes endPos
      | .overflow endPos =>
        result = .scalar (.bool false) ∧
        DecoderState after decId view bytes endPos) ∧
    after.valid = true ∧ state.nextId ≤ after.nextId ∧
    (∀ id, id ≠ decId → id ≠ outId → id ≠ presentId → id < state.nextId →
      after.heap.lookup id = state.heap.lookup id)

private theorem eval_testError_true_err {args : List Value} {env : MemoryAir.Env} {s : State}
    {id : Nat} {sty : Scalar.Ty} {errs : List String} {name : String}
    (hget : env id = some (.errorScalar sty errs (.inl name)))
    (hmem : name ∈ errs) :
    (MemoryAir.Prim.testError true (.local id)).eval args env s =
      (.ok (.scalar (.bool false)), s) := by
  simp [MemoryAir.Prim.eval, MemoryAir.Prim.transition, MemoryAir.Ref.eval, hget,
    Value.valid, hmem, Memory.testError, bind, Except.bind]

private theorem decode_compact_body_checked (fnId : Nat) (fn : Function)
    (hfn : Generated.functions[fnId]? = some fn)
    (hbody : fn = Generated.fn_decode_compact_bytes)
    (state : State) (decId outId presentId : Nat) (view : ByteArray.View)
    (bytes : Nat → BitVec 8) (pos : Nat)
    (dec : DecoderState state decId view bytes pos)
    (hend : ViewEndInAddressSpace state view)
    (hout : RootWritable state (.slice false byte) outId)
    (hpresent : RootWritable state byte presentId)
    (hneDecOut : outId ≠ decId) (hneViewOut : outId ≠ view.address.allocation)
    (hneDecPres : presentId ≠ decId) (hneViewPres : presentId ≠ view.address.allocation)
    (hneOutPres : presentId ≠ outId)
    (outOlder : outId < state.nextId) (presOlder : presentId < state.nextId) :
    Triple (invoke Generated.functions fnId
        [decoderPtr decId, slicePtrVal outId, u8PtrVal presentId])
      (fun before => before = state)
      (decodeCompactPost state decId outId presentId view bytes pos)
      (fun fault _ => fault = .outOfMemory) := by
  have initialFrame := StackFrame.refl state dec.valid
  have decOlder := dec.older_dec
  have viewOlder := dec.older_view
  have lenBound := dec.lenBound
  change Triple (verify Generated.functions fnId
    [decoderPtr decId, slicePtrVal outId, u8PtrVal presentId] (fun _ _ _ => True)) _ _ _
  rw [verify_at _ _ fn hfn, hbody]
  dsimp only [Generated.fn_decode_compact_bytes]
  machine_vcgen
  · clear_accepts
    obtain rfl : _ = state := by assumption
    change wp (invoke Generated.functions Generated.FunctionId.fn_compactSpan _) _ _ _
    apply (compactSpan_spec decId outId view bytes pos hneDecOut hneViewOut _ _ _).le_wp
    simp only [meet_prop_eq_and, iInf_prop_eq_forall, himp_prop_eq_imp, ofProp_prop_eq, compactSpanContract]
    refine ⟨⟨?_, ?_, ?_, ?_, ?_⟩, ⟨?_, ?_⟩⟩
    · machine_normalize [usize, byte]; air_reduce
    · machine_normalize [usize, byte]
      air_reduce; air_byte_prepare; air_record_prepare; decoder_prepare; air_reduce
      air_byte_finish (verbose := false) [
        → DecoderState.stack, → DecoderState.valid, → DecoderState.root,
        Value.hasType, Value.type, Value.valid]
    · refine hend.of_lookup ((DecoderStep.of_stack ?_).other view.address.allocation dec.disjoint.symm viewOlder)
      machine_normalize [usize, byte]
      air_reduce; air_byte_prepare; air_record_prepare; decoder_prepare; air_reduce
      air_byte_finish (verbose := false) [
        → DecoderState.stack, → DecoderState.valid, → DecoderState.root,
        Value.hasType, Value.type, Value.valid]
    · refine rootWritable_of_decoderStep hout (DecoderStep.of_stack ?_) hneDecOut outOlder
      machine_normalize [usize, byte]
      air_reduce; air_byte_prepare; air_record_prepare; decoder_prepare; air_reduce
      air_byte_finish (verbose := false) [
        → DecoderState.stack, → DecoderState.valid, → DecoderState.root,
        Value.hasType, Value.type, Value.valid]
    · refine Nat.lt_of_lt_of_le outOlder (DecoderStep.of_stack (decId := decId) ?_).nextId
      machine_normalize [usize, byte]
      air_reduce; air_byte_prepare; air_record_prepare; decoder_prepare; air_reduce
      air_byte_finish (verbose := false) [
        → DecoderState.stack, → DecoderState.valid, → DecoderState.root,
        Value.hasType, Value.type, Value.valid]
    · intro res s1 hspan
      obtain ⟨hres, hstep1⟩ := hspan
      have hstepAll := (DecoderOutStep.of_decoderStep (decId := decId) (outId := outId)
        (DecoderStep.of_stack (initialFrame.trans (by
          machine_normalize [usize, byte]
          air_reduce; air_byte_prepare; air_record_prepare; decoder_prepare; air_reduce
          air_byte_finish (verbose := false) [
            → DecoderState.stack, → DecoderState.valid, → DecoderState.root,
            Value.hasType, Value.type, Value.valid])))).trans hstep1
      have hpres1 : RootWritable s1 byte presentId := by
        obtain ⟨cell, hfound, hty, hperm⟩ := hpresent
        exact ⟨cell, (hstepAll.other presentId hneDecPres hneOutPres presOlder).trans hfound, hty, hperm⟩
      constructor
      · intro _
        apply generalize_code_env
        intro env8 henv8
        have hget2_8 : env8 2 = some (u8PtrVal presentId) := by
          subst henv8; machine_normalize [usize, byte]; air_reduce
        have hget8_8 : env8 8 = some res := by
          subst henv8; simp [Control.Env.set]
        cases hspec : compactSpanSpec bytes view.length pos with
        | okNull endPos =>
          simp only [hspec] at hres
          rcases hres with ⟨rfl, hdec1⟩
          apply step_bind_memory (v := .scalar (.bool true)) (s' := s1)
          · exact eval_testError_ok (nonError := true) (sty := .int false 8) (sv := .int false 8 0)
              (by simpa [okU8] using hget8_8) rfl (by decide)
          · decide
          apply step_branch_true
          · exact ref_eval_local (by simp [Control.Env.set]) (by decide)
          apply step_bind_memory (v := .scalar (.int false 8 0)) (s' := s1)
          · exact eval_unwrapError_ok (sty := .int false 8) (errs := protoErrors) (sv := .int false 8 0)
              (by simp [Control.Env.set, hget8_8, okU8]) rfl (by decide)
          · decide
          apply step_jump (v := .scalar (.int false 8 0))
          · exact ref_eval_local (by simp [Control.Env.set]) (by decide)
          · apply finish_jump_block (by decide)
            have ⟨s2, hstoreP⟩ := u8_store_ok hdec1.valid hpres1 (by decide : 0 < 256)
            have hloadP2 : load s2 (u8PtrVal presentId) = .ok (.scalar (.int false 8 0)) :=
              load_after_store s1 (u8PtrVal presentId) _ s2 hstoreP
            have ⟨hval2, hnid12, hother12⟩ := store_other_lookup hdec1.valid hstoreP
            have hdec2 : DecoderState s2 decId view bytes endPos :=
              store_u8_preserves_decoder hdec1 hneDecPres hneViewPres hstoreP
            apply step_bind_memory (v := .scalar .unit) (s' := s2)
            · exact eval_store (by simp [Control.Env.set]; exact hget2_8)
                rfl rfl (by decide) hstoreP
            · rfl
            apply step_ret (v := .scalar (.bool true))
            · rfl
            · exact finish_returned_scope (by decide) (by
                refine ⟨?_, cleanup_preserves_valid _ s2 hval2,
                  by have := hstepAll.nextId; simp [Memory.cleanup]; omega,
                  fun id hne1 hne2 hne3 hlt => by
                    rw [cleanup_lookup_older s2 _ id hlt, hother12 id hne3,
                      hstepAll.other id hne1 hne2 hlt]⟩
                simp [hspec]
                refine ⟨hdec2.cleanup decOlder viewOlder, ?_⟩
                exact load_of_lookup_eq hval2 (cleanup_preserves_valid _ s2 hval2)
                  (cleanup_lookup_older s2 _ presentId presOlder) hloadP2)
        | okSlice start len endPos =>
          simp only [hspec] at hres
          rcases hres with ⟨rfl, hdec1, hloadOut1⟩
          apply step_bind_memory (v := .scalar (.bool true)) (s' := s1)
          · exact eval_testError_ok (nonError := true) (sty := .int false 8) (sv := .int false 8 1)
              (by simpa [okU8] using hget8_8) rfl (by decide)
          · decide
          apply step_branch_true
          · exact ref_eval_local (by simp [Control.Env.set]) (by decide)
          apply step_bind_memory (v := .scalar (.int false 8 1)) (s' := s1)
          · exact eval_unwrapError_ok (sty := .int false 8) (errs := protoErrors) (sv := .int false 8 1)
              (by simp [Control.Env.set, hget8_8, okU8]) rfl (by decide)
          · decide
          apply step_jump (v := .scalar (.int false 8 1))
          · exact ref_eval_local (by simp [Control.Env.set]) (by decide)
          · apply finish_jump_block (by decide)
            have ⟨s2, hstoreP⟩ := u8_store_ok hdec1.valid hpres1 (by decide : 1 < 256)
            have hloadP2 : load s2 (u8PtrVal presentId) = .ok (.scalar (.int false 8 1)) :=
              load_after_store s1 (u8PtrVal presentId) _ s2 hstoreP
            have ⟨hval2, hnid12, hother12⟩ := store_other_lookup hdec1.valid hstoreP
            have hdec2 : DecoderState s2 decId view bytes endPos :=
              store_u8_preserves_decoder hdec1 hneDecPres hneViewPres hstoreP
            have hloadOut2 : load s2 (slicePtrVal outId) = .ok (.slice (.slice false byte) (view.at start) len) :=
              load_of_lookup_eq hdec1.valid hval2 (hother12 outId (Ne.symm hneOutPres)) hloadOut1
            apply step_bind_memory (v := .scalar .unit) (s' := s2)
            · exact eval_store (by simp [Control.Env.set]; exact hget2_8)
                rfl rfl (by decide) hstoreP
            · rfl
            apply step_ret (v := .scalar (.bool true))
            · rfl
            · exact finish_returned_scope (by decide) (by
                refine ⟨?_, cleanup_preserves_valid _ s2 hval2,
                  by have := hstepAll.nextId; simp [Memory.cleanup]; omega,
                  fun id hne1 hne2 hne3 hlt => by
                    rw [cleanup_lookup_older s2 _ id hlt, hother12 id hne3,
                      hstepAll.other id hne1 hne2 hlt]⟩
                simp [hspec]
                refine ⟨hdec2.cleanup decOlder viewOlder, ?_, ?_⟩
                · exact load_of_lookup_eq hval2 (cleanup_preserves_valid _ s2 hval2)
                    (cleanup_lookup_older s2 _ outId outOlder) hloadOut2
                · exact load_of_lookup_eq hval2 (cleanup_preserves_valid _ s2 hval2)
                    (cleanup_lookup_older s2 _ presentId presOlder) hloadP2)
        | truncated endPos =>
          simp only [hspec] at hres
          rcases hres with ⟨rfl, hdec1⟩
          apply step_bind_memory (v := .scalar (.bool false)) (s' := s1)
          · exact eval_testError_true_err (sty := .int false 8) (errs := protoErrors) (name := "Truncated")
              (by simpa [errU8Truncated] using hget8_8) (by decide)
          · decide
          apply step_branch_false
          · exact ref_eval_local (by simp [Control.Env.set]) (by decide)
          apply step_bind_memory (v := .errorValue .tag protoErrors (some "Truncated")) (s' := s1)
          · exact eval_unwrapError_err (sty := .int false 8) (errs := protoErrors) (name := "Truncated")
              (by simp [Control.Env.set, hget8_8, errU8Truncated]) (by decide)
          · decide
          apply step_ret (v := .scalar (.bool false))
          · rfl
          · exact finish_return_block (finish_returned_scope (by decide) (by
              refine ⟨?_, cleanup_preserves_valid _ s1 hdec1.valid,
                by have := hstepAll.nextId; simp [Memory.cleanup]; omega,
                fun id hne1 hne2 _ hlt => by
                  rw [cleanup_lookup_older s1 _ id hlt, hstepAll.other id hne1 hne2 hlt]⟩
              simp [hspec]
              exact hdec1.cleanup decOlder viewOlder))
        | overflow endPos =>
          simp only [hspec] at hres
          rcases hres with ⟨rfl, hdec1⟩
          apply step_bind_memory (v := .scalar (.bool false)) (s' := s1)
          · exact eval_testError_true_err (sty := .int false 8) (errs := protoErrors) (name := "Overflow")
              (by simpa [errU8Overflow] using hget8_8) (by decide)
          · decide
          apply step_branch_false
          · exact ref_eval_local (by simp [Control.Env.set]) (by decide)
          apply step_bind_memory (v := .errorValue .tag protoErrors (some "Overflow")) (s' := s1)
          · exact eval_unwrapError_err (sty := .int false 8) (errs := protoErrors) (name := "Overflow")
              (by simp [Control.Env.set, hget8_8, errU8Overflow]) (by decide)
          · decide
          apply step_ret (v := .scalar (.bool false))
          · rfl
          · exact finish_return_block (finish_returned_scope (by decide) (by
              refine ⟨?_, cleanup_preserves_valid _ s1 hdec1.valid,
                by have := hstepAll.nextId; simp [Memory.cleanup]; omega,
                fun id hne1 hne2 _ hlt => by
                  rw [cleanup_lookup_older s1 _ id hlt, hstepAll.other id hne1 hne2 hlt]⟩
              simp [hspec]
              exact hdec1.cleanup decOlder viewOlder))
      · intro hnotty
        cases hspec : compactSpanSpec bytes view.length pos with
        | okNull _ => simp [hspec] at hres; rcases hres with ⟨rfl, _⟩; exact False.elim (hnotty (by decide))
        | okSlice _ _ _ => simp [hspec] at hres; rcases hres with ⟨rfl, _⟩; exact False.elim (hnotty (by decide))
        | truncated _ => simp [hspec] at hres; rcases hres with ⟨rfl, _⟩; exact False.elim (hnotty (by decide))
        | overflow _ => simp [hspec] at hres; rcases hres with ⟨rfl, _⟩; exact False.elim (hnotty (by decide))
    · intro fault s1 hfault
      subst hfault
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

theorem decode_compact_bytes_checked (state : State) (decId outId presentId : Nat)
    (view : ByteArray.View) (bytes : Nat → BitVec 8) (pos : Nat)
    (dec : DecoderState state decId view bytes pos)
    (hend : ViewEndInAddressSpace state view)
    (hout : RootWritable state (.slice false byte) outId)
    (hpresent : RootWritable state byte presentId)
    (hneDecOut : outId ≠ decId) (hneViewOut : outId ≠ view.address.allocation)
    (hneDecPres : presentId ≠ decId) (hneViewPres : presentId ≠ view.address.allocation)
    (hneOutPres : presentId ≠ outId)
    (outOlder : outId < state.nextId) (presOlder : presentId < state.nextId) :
    Triple (invoke Generated.functions Generated.FunctionId.fn_decode_compact_bytes
        [decoderPtr decId, slicePtrVal outId, u8PtrVal presentId])
      (fun before => before = state)
      (decodeCompactPost state decId outId presentId view bytes pos)
      (fun fault _ => fault = .outOfMemory) :=
  decode_compact_body_checked Generated.FunctionId.fn_decode_compact_bytes
    Generated.fn_decode_compact_bytes rfl rfl state decId outId presentId view bytes pos
    dec hend hout hpresent hneDecOut hneViewOut hneDecPres hneViewPres hneOutPres outOlder presOlder

theorem decode_compact_string_checked (state : State) (decId outId presentId : Nat)
    (view : ByteArray.View) (bytes : Nat → BitVec 8) (pos : Nat)
    (dec : DecoderState state decId view bytes pos)
    (hend : ViewEndInAddressSpace state view)
    (hout : RootWritable state (.slice false byte) outId)
    (hpresent : RootWritable state byte presentId)
    (hneDecOut : outId ≠ decId) (hneViewOut : outId ≠ view.address.allocation)
    (hneDecPres : presentId ≠ decId) (hneViewPres : presentId ≠ view.address.allocation)
    (hneOutPres : presentId ≠ outId)
    (outOlder : outId < state.nextId) (presOlder : presentId < state.nextId) :
    Triple (invoke Generated.functions Generated.FunctionId.fn_decode_compact_string
        [decoderPtr decId, slicePtrVal outId, u8PtrVal presentId])
      (fun before => before = state)
      (decodeCompactPost state decId outId presentId view bytes pos)
      (fun fault _ => fault = .outOfMemory) :=
  decode_compact_body_checked Generated.FunctionId.fn_decode_compact_string
    Generated.fn_decode_compact_string rfl rfl state decId outId presentId view bytes pos
    dec hend hout hpresent hneDecOut hneViewOut hneDecPres hneViewPres hneOutPres outOlder presOlder

end WireDecoders
