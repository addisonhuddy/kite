import WireDecoders.Generated
import Compiler.ZigAir.Verify.Machine
import Compiler.ZigAir.Verify.Bytes
import Compiler.ZigAir.Verify.Records

namespace WireDecoders
open Compiler.ZigAir Compiler.ZigAir.Memory MemoryCallMachine Std.WP Lean.Order
open MemoryAir.Verify
set_option maxRecDepth 8192
set_option maxHeartbeats 4000000

abbrev byte : Ty := .scalar (.int false 8)
abbrev protoErrors : List String :=
  ["Truncated", "Overflow", "NegativeLength", "OutOfMemory", "WriteFailed"]

abbrev decoderType : Ty :=
  .aggregate "decoders.Decoder" ⟨24, 8⟩
    [(0, .object (.slice false byte)), (16, .scalar (.int false 64))]

abbrev decoderPtr (id : Nat) : Value :=
  .pointer (.pointer true false decoderType) ⟨id, 0⟩

abbrev sizeVal (n : Int) : Value := .scalar (.int false 64 n)

theorem posField : ScalarField decoderType 16 (.int false 64) :=
  ⟨⟨24, 8⟩, ⟨8, 8⟩, rfl, by decide, rfl, by decide, by decide, by decide, by decide, rfl, rfl⟩

abbrev okUnit : Value := .errorValue .result protoErrors none
abbrev errTruncated : Value := .errorValue .result protoErrors (some "Truncated")
abbrev errOverflow : Value := .errorValue .result protoErrors (some "Overflow")

theorem decoder_field_data (state : State) (decId : Nat)
    (valid : state.valid = true) (root : RootWritable state decoderType decId) :
    fieldPointer state (decoderPtr decId) 0 =
      .ok (.pointer (.pointer true false (.slice false byte)) ⟨decId, 0⟩) := by
  obtain ⟨cell, found, typed, perm⟩ := root
  have hacc := root_access state decId cell ⟨24, 8⟩ false valid found (typed ▸ rfl) (by decide) (fun _ => perm)
  have hlayout : decoderType.layout = some ⟨24, 8⟩ := rfl
  have hview : acceptsView cell.type 0 decoderType = true := by rw [typed]; rfl
  have hft : fieldType decoderType 0 = some (.slice false byte) := rfl
  simp [fieldPointer, hlayout, hacc, hview, hft, bind, Except.bind]

theorem decoder_field_pos (state : State) (decId : Nat)
    (valid : state.valid = true) (root : RootWritable state decoderType decId) :
    fieldPointer state (decoderPtr decId) 16 =
      .ok (.pointer (.pointer true false usize) ⟨decId, 16⟩) := by
  obtain ⟨cell, found, typed, perm⟩ := root
  have hacc := root_access state decId cell ⟨24, 8⟩ false valid found (typed ▸ rfl) (by decide) (fun _ => perm)
  have hlayout : decoderType.layout = some ⟨24, 8⟩ := rfl
  have hview : acceptsView cell.type 0 decoderType = true := by rw [typed]; rfl
  have hft : fieldType decoderType 16 = some usize := rfl
  simp [fieldPointer, hlayout, hacc, hview, hft, bind, Except.bind]

/-- A live, writable Decoder at `decId` with readable byte slice `view` holding `bytes` and cursor `pos`. -/
structure DecoderState (state : State) (decId : Nat) (view : ByteArray.View)
    (bytes : Nat → BitVec 8) (pos : Nat) : Prop where
  valid : state.valid = true
  root : RootWritable state decoderType decId
  region : ByteArray.Region state view false
  contents : ByteArray.Represents state view bytes
  disjoint : decId ≠ view.address.allocation
  posBound : pos < addressLimit
  dataLoad : load state (.pointer (.pointer true false (.slice false byte)) ⟨decId, 0⟩) =
    .ok (view.slice false)
  lenLoad : load state (.pointer (.pointer true false usize) ⟨decId, 8⟩) =
    .ok (sizeVal view.length)
  posLoad : load state (.pointer (.pointer true false usize) ⟨decId, 16⟩) =
    .ok (sizeVal pos)

theorem DecoderState.lenBound {state : State} {decId : Nat} {view : ByteArray.View}
    {bytes : Nat → BitVec 8} {pos : Nat}
    (dec : DecoderState state decId view bytes pos) : view.length < addressLimit :=
  dec.region.width dec.valid

theorem load_of_heap_eq {before after : State} {pointer : Value} {value : Value}
    (_afterValid : after.valid = true) (_sameHeap : after.heap = before.heap)
    (loaded : load before pointer = .ok value) : load after pointer = .ok value := by
  cases h : before.valid <;> simp_all [load, access]

theorem DecoderState.of_heap_eq {before after : State} {decId : Nat} {view : ByteArray.View}
    {bytes : Nat → BitVec 8} {pos : Nat}
    (dec : DecoderState before decId view bytes pos)
    (afterValid : after.valid = true) (sameHeap : after.heap = before.heap) :
    DecoderState after decId view bytes pos where
  valid := afterValid
  root := by
    obtain ⟨cell, found, typed, perm⟩ := dec.root
    exact ⟨cell, sameHeap.symm ▸ found, typed, perm⟩
  region := by
    obtain ⟨layout, cell, found, rest⟩ := dec.region
    exact ⟨layout, cell, sameHeap.symm ▸ found, rest⟩
  contents := fun i hi => load_of_heap_eq afterValid sameHeap (dec.contents i hi)
  disjoint := dec.disjoint
  posBound := dec.posBound
  dataLoad := load_of_heap_eq afterValid sameHeap dec.dataLoad
  lenLoad := load_of_heap_eq afterValid sameHeap dec.lenLoad
  posLoad := load_of_heap_eq afterValid sameHeap dec.posLoad

theorem DecoderState.with_pos {before after : State} {decId : Nat} {view : ByteArray.View}
    {bytes : Nat → BitVec 8} {pos newPos : Nat}
    (dec : DecoderState before decId view bytes pos)
    (newBound : newPos < addressLimit)
    (stored : store before (.pointer (.pointer true false usize) ⟨decId, 16⟩) (sizeVal newPos) = .ok after) :
    DecoderState after decId view bytes newPos where
  valid := store_preserves_valid before _ _ after dec.valid stored
  root := RootWritable.stored before after _ _ _ _ dec.root stored
  region := dec.region.stored stored
  contents := by
    intro i hi
    have hneq : (view.at i).allocation ≠ decId := by
      simp [ByteArray.View.at]
      exact dec.disjoint.symm
    have hload := load_other_after_store before true false usize ⟨decId, 16⟩ (sizeVal newPos)
      after false false byte (view.at i) stored hneq
    rw [ByteArray.View.pointer, hload]
    exact dec.contents i hi
  disjoint := dec.disjoint
  posBound := newBound
  dataLoad := by
    rw [load_disjoint_after_scalar_store stored (by change 16 ∉ (Ty.slice false byte).readOffsets 0; decide)]
    exact dec.dataLoad
  lenLoad := by
    rw [load_disjoint_after_scalar_store stored (by change 16 ∉ usize.readOffsets 8; decide)]
    exact dec.lenLoad
  posLoad := load_after_store before _ _ after stored

end WireDecoders
