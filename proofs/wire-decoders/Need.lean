import WireDecoders.Common

namespace WireDecoders
open Compiler.ZigAir Compiler.ZigAir.Memory MemoryCallMachine Std.WP Lean.Order
open MemoryAir.Verify
set_option maxRecDepth 8192
set_option maxHeartbeats 4000000

theorem need_checked (state : State) (decId : Nat) (view : ByteArray.View)
    (bytes : Nat → BitVec 8) (pos n : Nat)
    (dec : DecoderState state decId view bytes pos) (nBound : n < addressLimit) :
    Triple (invoke Generated.functions Generated.FunctionId.fn_need [decoderPtr decId, sizeVal n])
      (fun before => before = state)
      (fun result after =>
        (if pos ≤ view.length ∧ n ≤ view.length - pos then result = okUnit else result = errTruncated) ∧
        after.valid = true ∧ state.nextId ≤ after.nextId ∧ after.heap = state.heap)
      (fun fault _ => fault = .outOfMemory) := by
  have initialFrame := StackFrame.refl state dec.valid
  have fData := decoder_field_data state decId dec.valid dec.root
  have fPos := decoder_field_pos state decId dec.valid dec.root
  have loadPos : LoadStep state (.pointer (.pointer true false usize) ⟨decId, 16⟩) (sizeVal pos) := ⟨dec.posLoad⟩
  have loadLen : LoadStep state (.pointer (.pointer true false usize) ⟨decId, 8⟩) (sizeVal view.length) := ⟨dec.lenLoad⟩
  have lenBound := dec.lenBound
  have posTyped := usize_typed pos dec.posBound
  have lenTyped := usize_typed view.length lenBound
  have nTyped := usize_typed n nBound
  change Triple (verify Generated.functions Generated.FunctionId.fn_need [decoderPtr decId, sizeVal n]
    (fun _ _ _ => False)) _ _ _
  rw [verify_at _ _ Generated.fn_need rfl]
  dsimp only [Generated.fn_need]
  machine_vcgen
  machine_normalize [usize]
  air_reduce
  all_goals air_byte_prepare
  all_goals air_record_prepare
  air_reduce
  all_goals air_byte_finish (verbose := false) [
    → allocate_pointer_fault, → fresh_pointer_store_no_fault,
    cleanup, StackFrame.nextId,
    Value.hasType, Value.type, Value.valid]

def needContract (decId : Nat) (view : ByteArray.View) (bytes : Nat → BitVec 8) (pos n : Nat) :
    MemoryCallMachine.Contract Generated.functions Generated.FunctionId.fn_need where
  precondition := fun args state =>
    args = [decoderPtr decId, sizeVal n] ∧ DecoderState state decId view bytes pos ∧ n < addressLimit
  postcondition := fun _ before result after =>
    (if pos ≤ view.length ∧ n ≤ view.length - pos then result = okUnit else result = errTruncated) ∧
    DecoderState after decId view bytes pos ∧ StackFrame before after ∧ after.heap = before.heap
  exceptions := fun _ _ fault _ => fault = .outOfMemory
  checked := by
    intro args state h fuel
    obtain ⟨rfl, dec, nBound⟩ := h
    have obs := sound _ _ _ _ (need_checked state decId view bytes pos n dec nBound) state rfl fuel
    exact MemoryCallMachine.Observes.mono _ _ _ _
      (fun result after ⟨hres, hval, hnid, hheap⟩ =>
        ⟨hres, dec.of_heap_eq hval hheap, ⟨dec.valid, hval, hnid, [], by simpa using hheap, by simp⟩, hheap⟩)
      (fun _ _ h => h) _ obs

theorem need_spec (decId : Nat) (view : ByteArray.View) (bytes : Nat → BitVec 8) (pos n : Nat)
    (args : List Value) (post : MemoryCallMachine.Postcondition) (errors : FaultCondition) :
    Triple (invoke Generated.functions Generated.FunctionId.fn_need args)
      (fun state => ⌜(needContract decId view bytes pos n).precondition args state⌝ ⊓
        ((⨅ result, ⨅ after, ⌜(needContract decId view bytes pos n).postcondition args state result after⌝ ⇨ post result after) ⊓
         (⨅ fault, ⨅ after, ⌜(needContract decId view bytes pos n).exceptions args state fault after⌝ ⇨ errors fault after)))
      post errors :=
  (needContract decId view bytes pos n).apply args post errors

end WireDecoders
