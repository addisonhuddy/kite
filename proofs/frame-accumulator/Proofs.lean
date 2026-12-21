import KiteFrameAccumulator.Generated
import Compiler.ZigAir.Scalar

namespace KiteFrameAccumulator
open Compiler.ZigAir Compiler.ZigAir.Scalar

theorem lengthBounds (len : Int) (nonneg : 0 ≤ len) (fits : len < 2 ^ 32) :
    Generated.fn_frameLengthStatus.run [.int false 32 len] =
      .ok (.int false 8 (if len < 4 then 1 else if 134217728 < len then 2 else 0)) := by
  change len < 4294967296 at fits
  by_cases short : len < 4 <;> by_cases large : 134217728 < len <;>
    simp [Generated.fn_frameLengthStatus, Program.run, Value.hasType, Value.valid, Value.type,
    Ty.contains, Ty.lower, Ty.upper, Code.eval, Control.Code.eval, controlSemantics, Prim.eval,
    Ref.eval, Control.Env.set, bind, Except.bind, Comparison.eval, Outcome.ofControl,
    nonneg, fits, short, large]

theorem progress (remaining received : Int) (remainingFits : remaining ≤ 134217728)
    (receivedNonneg : 0 ≤ received) (receivedFits : received ≤ remaining) :
    Generated.fn_frameRemaining.run [.int false 64 remaining, .int false 64 received] =
      .ok (.int false 64 (remaining - received)) ∧
      0 ≤ remaining - received ∧ remaining - received ≤ remaining ∧
      (remaining - received = 0 ↔ received = remaining) ∧
      (remaining - received = remaining ↔ received = 0) := by
  have remainingNonneg : 0 ≤ remaining := by omega
  have remainingUpper : remaining < 18446744073709551616 := by omega
  have receivedUpper : received < 18446744073709551616 := by omega
  have resultNonneg : 0 ≤ remaining - received := by omega
  have resultUpper : remaining - received < 18446744073709551616 := by omega
  refine ⟨?_, by omega, by omega, by omega, by omega⟩
  simp [Generated.fn_frameRemaining, Program.run, Value.hasType, Value.valid, Value.type,
    Ty.contains, Ty.lower, Ty.upper, Code.eval, Control.Code.eval, controlSemantics, Prim.eval,
    Ref.eval, Control.Env.set, bind, Except.bind, integer, Arithmetic.eval, normalize,
    Outcome.ofControl, remainingNonneg, remainingUpper, receivedNonneg, receivedUpper,
    receivedFits, resultNonneg, resultUpper]

end KiteFrameAccumulator
