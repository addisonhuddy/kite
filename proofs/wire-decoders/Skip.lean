import WireDecoders.Need
import WireDecoders.Helpers

namespace WireDecoders
open Compiler.ZigAir Compiler.ZigAir.Memory MemoryCallMachine Std.WP Lean.Order
open MemoryAir.Verify
set_option maxRecDepth 8192
set_option maxHeartbeats 4000000

theorem skip_checked (state : State) (decId : Nat) (view : ByteArray.View)
    (bytes : Nat → BitVec 8) (pos n : Nat)
    (dec : DecoderState state decId view bytes pos) (nBound : n < addressLimit) :
    Triple (invoke Generated.functions Generated.FunctionId.fn_skip [decoderPtr decId, sizeVal n])
      (fun before => before = state)
      (fun result after =>
        if pos ≤ view.length ∧ n ≤ view.length - pos then
          result = okUnit ∧ DecoderState after decId view bytes (pos + n)
        else
          result = errTruncated ∧ DecoderState after decId view bytes pos)
      (fun fault _ => fault = .outOfMemory) := by
  have initialFrame := StackFrame.refl state dec.valid
  have decOlder := dec.older_dec
  have viewOlder := dec.older_view
  have lenBound := dec.lenBound
  have nTyped := usize_typed n nBound
  have posTyped := usize_typed pos dec.posBound
  have pf := posField
  change Triple (verify Generated.functions Generated.FunctionId.fn_skip [decoderPtr decId, sizeVal n]
    (fun _ _ _ => False)) _ _ _
  rw [verify_at _ _ Generated.fn_skip rfl]
  dsimp only [Generated.fn_skip]
  by_cases hfit : pos ≤ view.length ∧ n ≤ view.length - pos
  · have haddBound : pos + n < addressLimit := by omega
    have haddEq : (pos : Int) + (n : Int) = ((pos + n : Nat) : Int) := by omega
    have addTyped := usize_typed (pos + n) haddBound
    machine_vcgen [need_spec decId view bytes pos n]
    machine_normalize [needContract, usize, hfit, protoErrors, okUnit, errTruncated, errOverflow,
      Memory.testError, Memory.unwrapError, wrapError_truncated, wrapError_overflow,
      wrapScalarError_truncated, wrapScalarError_overflow, Memory.wrapError, Memory.wrapScalarError]
    air_reduce
    all_goals air_byte_prepare
    all_goals air_record_prepare
    all_goals decoder_prepare
    air_reduce
    all_goals air_byte_finish (verbose := false) [
      → allocate_pointer_fault, → fresh_pointer_store_no_fault,
      → DecoderState.stack, load_after_same_heap, DecoderState.with_pos_step,
      → decoder_field_pos, → DecoderState.valid, → DecoderState.root, → DecoderState.posLoad,
      → DecoderState.lenBound, → ScalarField.store_no_fault, → load_of_heap_eq,
      → load_readonly_of_heap_eq, → DecoderState.posBound, Int.natCast_add,
      okUnit_hasType, errTruncated_hasType, errOverflow_hasType, Value.hasType, Value.type, Value.valid]
  · machine_vcgen [need_spec decId view bytes pos n]
    machine_normalize [needContract, usize, hfit, protoErrors, okUnit, errTruncated, errOverflow,
      Memory.testError, Memory.unwrapError, wrapError_truncated, wrapError_overflow,
      wrapScalarError_truncated, wrapScalarError_overflow, Memory.wrapError, Memory.wrapScalarError]
    air_reduce
    all_goals air_byte_prepare
    all_goals air_record_prepare
    all_goals decoder_prepare
    air_reduce
    all_goals air_byte_finish (verbose := false) [
      → allocate_pointer_fault, → fresh_pointer_store_no_fault,
      → DecoderState.stack, → DecoderState.valid, → DecoderState.root,
      okUnit_hasType, errTruncated_hasType, errOverflow_hasType, Value.hasType, Value.type, Value.valid]

def skipContract (decId : Nat) (view : ByteArray.View) (bytes : Nat → BitVec 8) (pos n : Nat) :
    MemoryCallMachine.Contract Generated.functions Generated.FunctionId.fn_skip where
  precondition := fun args state =>
    args = [decoderPtr decId, sizeVal n] ∧ DecoderState state decId view bytes pos ∧ n < addressLimit
  postcondition := fun _ _ result after =>
    if pos ≤ view.length ∧ n ≤ view.length - pos then
      result = okUnit ∧ DecoderState after decId view bytes (pos + n)
    else
      result = errTruncated ∧ DecoderState after decId view bytes pos
  exceptions := fun _ _ fault _ => fault = .outOfMemory
  checked := by
    intro args state h fuel
    obtain ⟨rfl, dec, nBound⟩ := h
    exact sound _ _ _ _ (skip_checked state decId view bytes pos n dec nBound) state rfl fuel

theorem skip_spec (decId : Nat) (view : ByteArray.View) (bytes : Nat → BitVec 8) (pos n : Nat)
    (args : List Value) (post : MemoryCallMachine.Postcondition) (errors : FaultCondition) :
    Triple (invoke Generated.functions Generated.FunctionId.fn_skip args)
      (fun state => ⌜(skipContract decId view bytes pos n).precondition args state⌝ ⊓
        ((⨅ result, ⨅ after, ⌜(skipContract decId view bytes pos n).postcondition args state result after⌝ ⇨ post result after) ⊓
         (⨅ fault, ⨅ after, ⌜(skipContract decId view bytes pos n).exceptions args state fault after⌝ ⇨ errors fault after)))
      post errors :=
  (skipContract decId view bytes pos n).apply args post errors

end WireDecoders
