import KiteRecordBatchPrefix.Generated
import Compiler.ZigAir.Scalar

namespace KiteRecordBatchPrefix
open Compiler.ZigAir Compiler.ZigAir.Scalar

private def bigEndian32 (word : Int) : List Int :=
  [word / 16777216 % 256, word / 65536 % 256, word / 256 % 256, word % 256]

private theorem divFits (word divisor : Int) (nonneg : 0 ≤ word) (fits : word < 4294967296) :
    word / divisor < 4294967296 :=
  Int.lt_of_le_of_lt (Int.ediv_le_self divisor nonneg) fits

theorem layout (length crc : Int) (lengthNonneg : 0 ≤ length) (lengthFits : length < 2 ^ 32)
    (crcNonneg : 0 ≤ crc) (crcFits : crc < 2 ^ 32) :
    (List.range 21).map (fun index =>
      Generated.fn_recordBatchPrefixByte.run
        [.int false 8 (index : Nat), .int false 32 length, .int false 32 crc]) =
    (List.replicate 8 0 ++ bigEndian32 length ++ List.replicate 4 255 ++ [2] ++ bigEndian32 crc).map
      (fun byte => .ok (.int false 8 byte)) := by
  change length < 4294967296 at lengthFits
  change crc < 4294967296 at crcFits
  simp [List.range_succ, bigEndian32, Generated.fn_recordBatchPrefixByte, Program.run, Value.hasType,
    Value.valid, Value.type, Ty.contains, Ty.lower, Ty.upper, Code.eval, Control.Code.eval,
    controlSemantics, Prim.eval, Ref.eval, Control.Env.set, bind, Except.bind, integer,
    Arithmetic.eval, normalize, Outcome.ofControl, shiftCountWidth, Nat.shiftRight_eq_div_pow,
    Int.max_eq_left lengthNonneg, Int.max_eq_left crcNonneg,
    lengthNonneg, lengthFits, crcNonneg, crcFits, Int.ediv_nonneg lengthNonneg,
    Int.ediv_nonneg crcNonneg, fun n => divFits length n lengthNonneg lengthFits,
    fun n => divFits crc n crcNonneg crcFits,
    Int.emod_nonneg _ (by decide : (256 : Int) ≠ 0),
    Int.emod_lt_of_pos _ (by decide : (0 : Int) < 256)]

end KiteRecordBatchPrefix
