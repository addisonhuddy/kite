import KiteCrc32c.Generated
import Compiler.ZigAir.Scalar

namespace KiteCrc32c
open Compiler.ZigAir.Scalar

private def reflectedStep (remainder : Nat) : Nat :=
  if remainder % 2 = 0 then remainder / 2 else (remainder / 2) ^^^ 0x82f63b78

private def reflectedRemainder (index : Fin 256) : Nat :=
  Nat.rec index.val (fun _ remainder => reflectedStep remainder) 8

local instance (actual : Result) (expected : Value) : Decidable (actual = .ok expected) :=
  match actual with
  | .error _ => isFalse (by intro h; cases h)
  | .ok value =>
    match decEq value expected with
    | isTrue h => isTrue (congrArg Except.ok h)
    | isFalse h => isFalse fun eq => h (Except.ok.inj eq)

set_option maxRecDepth 8192 in
set_option maxHeartbeats 2000000 in
theorem tableEntries : ∀ index : Fin 256,
    Generated.fn_crc32cTableEntry.run [.int false 8 index.val] =
      .ok (.int false 32 (reflectedRemainder index)) := by
  decide +kernel

end KiteCrc32c
