import WireDecoders.Need
import WireDecoders.Helpers

namespace WireDecoders
open Compiler.ZigAir Compiler.ZigAir.Memory MemoryCallMachine Std.WP Lean.Order
open MemoryAir.Verify
set_option maxRecDepth 8192
set_option maxHeartbeats 4000000

abbrev okU8 (b : BitVec 8) : Value :=
  .errorScalar (.int false 8) protoErrors (.inr (.int false 8 b.toNat))

abbrev errU8Truncated : Value :=
  .errorScalar (.int false 8) protoErrors (.inl "Truncated")

theorem u8v_checked (state : State) (decId : Nat) (view : ByteArray.View)
    (bytes : Nat → BitVec 8) (pos : Nat)
    (dec : DecoderState state decId view bytes pos) :
    Triple (invoke Generated.functions Generated.FunctionId.fn_u8v [decoderPtr decId])
      (fun before => before = state)
      (fun result after =>
        (if pos < view.length then
          result = okU8 (bytes pos) ∧ DecoderState after decId view bytes (pos + 1)
        else
          result = errU8Truncated ∧ DecoderState after decId view bytes pos) ∧
        DecoderStep decId state after)
      (fun fault _ => fault = .outOfMemory) := by
  have initialFrame := StackFrame.refl state dec.valid
  have decOlder := dec.older_dec
  have viewOlder := dec.older_view
  have lenBound := dec.lenBound
  have posTyped := usize_typed pos dec.posBound
  have oneTyped := usize_typed 1 (by decide)
  have pf := posField
  change Triple (verify Generated.functions Generated.FunctionId.fn_u8v [decoderPtr decId]
    (fun _ _ _ => False)) _ _ _
  rw [verify_at _ _ Generated.fn_u8v rfl]
  dsimp only [Generated.fn_u8v]
  by_cases hfit : pos < view.length
  · have hcond : pos ≤ view.length ∧ 1 ≤ view.length - pos := by omega
    have hlt : pos + 1 ≤ view.length := by omega
    have hfit2 : pos < view.length := hfit
    have haddBound : pos + 1 < addressLimit := by omega
    have haddEq : (pos : Int) + 1 = ((pos + 1 : Nat) : Int) := by omega
    have addTyped := usize_typed (pos + 1) haddBound
    simp only [hfit, ↓reduceIte]
    machine_vcgen [need_spec decId view bytes pos 1]
    machine_normalize [needContract, usize, hcond,
      okUnit, errTruncated, errOverflow, okU8, errU8Truncated,
      Memory.testError, Memory.unwrapError, wrapError_truncated, wrapError_overflow,
      wrapScalarError_truncated, wrapScalarError_overflow, Memory.wrapError]
    air_reduce
    all_goals air_byte_prepare
    all_goals air_record_prepare
    all_goals decoder_prepare
    air_reduce
    all_goals try (
      have bWrap := wrapScalarError_u8 (bytes pos)
      have bTyped := okU8_hasType (bytes pos)
      have sliceTyped := dec.slice_hasType
      have haddEq2 : (pos : Int) + 1 = ((pos + 1 : Nat) : Int) := by omega
      air_byte_finish (verbose := false) [
      → allocate_pointer_fault, → fresh_pointer_store_no_fault,
      → DecoderState.stack, load_after_same_heap, DecoderState.with_pos_step,
      → decoder_field_data, → decoder_field_pos, → DecoderState.byte_element_ptr,
      → DecoderState.byte_load,
      → DecoderState.valid, → DecoderState.root, → DecoderState.dataLoad, → DecoderState.posLoad,
      → DecoderState.contents, → DecoderState.lenBound, → ScalarField.store_no_fault,
      → load_of_heap_eq, → load_readonly_of_heap_eq, → DecoderState.posBound, Int.natCast_add, Int.toNat_natCast,
      DecoderStep.of_stack, DecoderStep.trans,
      okUnit_hasType, errTruncated_hasType, errTag_truncated_hasType, errScalar_truncated_hasType, okU8_hasType, wrapScalarError_u8, wrapScalarError_scalar,
      ByteArray.View.slice, ByteArray.number, ByteArray.number_valid, ByteArray.number_typed,
      Scalar.Value.hasType, Scalar.Value.type, Scalar.Value.valid, Value.hasType, Value.type, Value.valid])
    refine ⟨⟨?_, ?_⟩, ?_⟩
    · have bWrap := wrapScalarError_u8 (bytes pos)
      air_byte_finish (verbose := false) [
        → DecoderState.stack, load_after_same_heap, → DecoderState.byte_element_ptr,
        → DecoderState.byte_load, → DecoderState.valid, → DecoderState.root,
        ByteArray.View.slice, ByteArray.number]
    · have haddEq2 : (pos : Int) + 1 = ((pos + 1 : Nat) : Int) := by omega
      air_byte_finish (verbose := false) [
        → DecoderState.stack, load_after_same_heap, DecoderState.with_pos_step,
        → decoder_field_pos, → DecoderState.valid, → DecoderState.root, → DecoderState.posLoad,
        → DecoderState.lenBound, → DecoderState.posBound, Int.natCast_add]
    · exact DecoderStep.of_stack_pos_store_cleanup ‹StackFrame _ _› ‹StoreStep _ _ _ _›
  · have hcond : ¬(pos ≤ view.length ∧ 1 ≤ view.length - pos) := by omega
    simp only [hfit, ↓reduceIte]
    machine_vcgen [need_spec decId view bytes pos 1]
    machine_normalize [needContract, usize, hcond,
      okUnit, errTruncated, errOverflow, okU8, errU8Truncated,
      Memory.testError, Memory.unwrapError, wrapError_truncated, wrapError_overflow,
      wrapScalarError_truncated, wrapScalarError_overflow, Memory.wrapError]
    air_reduce
    all_goals air_byte_prepare
    all_goals air_record_prepare
    all_goals decoder_prepare
    air_reduce
    all_goals air_byte_finish (verbose := false) [
      → allocate_pointer_fault, → fresh_pointer_store_no_fault,
      → DecoderState.stack, → DecoderState.valid, → DecoderState.root,
      DecoderStep.of_stack,
      okUnit_hasType, errTruncated_hasType, errTag_truncated_hasType, errScalar_truncated_hasType,
      Scalar.Value.hasType, Scalar.Value.type, Scalar.Value.valid, Value.hasType, Value.type, Value.valid]

def u8vContract (decId : Nat) (view : ByteArray.View) (bytes : Nat → BitVec 8) (pos : Nat) :
    MemoryCallMachine.Contract Generated.functions Generated.FunctionId.fn_u8v where
  precondition := fun args state =>
    args = [decoderPtr decId] ∧ DecoderState state decId view bytes pos
  postcondition := fun _ before result after =>
    (if pos < view.length then
      result = okU8 (bytes pos) ∧ DecoderState after decId view bytes (pos + 1)
    else
      result = errU8Truncated ∧ DecoderState after decId view bytes pos) ∧
    DecoderStep decId before after
  exceptions := fun _ _ fault _ => fault = .outOfMemory
  checked := by
    intro args state h fuel
    obtain ⟨rfl, dec⟩ := h
    exact sound _ _ _ _ (u8v_checked state decId view bytes pos dec) state rfl fuel

theorem u8v_spec (decId : Nat) (view : ByteArray.View) (bytes : Nat → BitVec 8) (pos : Nat)
    (args : List Value) (post : MemoryCallMachine.Postcondition) (errors : FaultCondition) :
    Triple (invoke Generated.functions Generated.FunctionId.fn_u8v args)
      (fun state => ⌜(u8vContract decId view bytes pos).precondition args state⌝ ⊓
        ((⨅ result, ⨅ after, ⌜(u8vContract decId view bytes pos).postcondition args state result after⌝ ⇨ post result after) ⊓
         (⨅ fault, ⨅ after, ⌜(u8vContract decId view bytes pos).exceptions args state fault after⌝ ⇨ errors fault after)))
      post errors :=
  (u8vContract decId view bytes pos).apply args post errors


end WireDecoders
