import KiteAdvanceSequence.Generated
import Compiler.ZigAir.Scalar

namespace KiteAdvanceSequence
open Compiler.ZigAir
open Compiler.ZigAir.Scalar

theorem wraps (base count : Int) (baseNonneg : 0 ≤ base) (baseFits : base < 2 ^ 31)
    (countNonneg : 0 ≤ count) (countFits : count < 2 ^ 64) :
    Generated.fn_advanceSequence.run [.int true 32 base, .int false 64 count] =
      .ok (.int true 32 ((base + count) % (2 ^ 31))) := by
  change base < 2147483648 at baseFits
  change count < 18446744073709551616 at countFits
  have baseLower : -2147483648 ≤ base := by omega
  have countResidueLower : 0 ≤ count % 2147483648 := by omega
  have countResidueUpper : count % 2147483648 < 2147483648 := by omega
  have resultLower : 0 ≤ (base + count) % 2147483648 := by omega
  have resultUpper : (base + count) % 2147483648 < 2147483648 := by omega
  have resultSignedLower : -2147483648 ≤ (base + count) % 2147483648 := by omega
  simp [Generated.fn_advanceSequence, Program.run, Value.hasType, Value.valid, Value.type,
    Ty.contains, Ty.lower, Ty.upper, Code.eval, Control.Code.eval, controlSemantics, Prim.eval,
    Ref.eval, Control.Env.set, bind, Except.bind, integer, Arithmetic.eval, normalize,
    Outcome.ofControl, baseLower, baseNonneg, baseFits, countNonneg, countFits, countResidueLower,
    countResidueUpper, resultLower, resultUpper, resultSignedLower, Int.add_emod_emod]

end KiteAdvanceSequence
