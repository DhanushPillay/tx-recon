/// Payment fee math pinned to the Python pipeline implementation
/// (src/processing/fee_engine.py) by console/fixtures/fee_cases.json.
class FeeBreakdown {
  const FeeBreakdown({
    required this.feePaise,
    required this.gstPaise,
    required this.netPaise,
  });

  /// Total fee in paise: MDR plus GST.
  final int feePaise;

  /// GST portion of [feePaise].
  final int gstPaise;

  /// Amount settled to the merchant: gross minus [feePaise].
  final int netPaise;
}

/// Round half up, matching the Python engine's `(n + 5000) // 10000`.
int _roundDiv(int numerator, int denominator) =>
    (numerator + denominator ~/ 2) ~/ denominator;

/// Computes the fee breakdown for [amountPaise] at [mdrBps] basis points of
/// MDR and [gstBps] basis points of GST on the MDR.
FeeBreakdown computeFee(
  int amountPaise, {
  required int mdrBps,
  required int gstBps,
}) {
  if (amountPaise < 0) {
    throw ArgumentError.value(amountPaise, 'amountPaise', 'must be >= 0');
  }
  if (mdrBps < 0) throw ArgumentError.value(mdrBps, 'mdrBps', 'must be >= 0');
  if (gstBps < 0) throw ArgumentError.value(gstBps, 'gstBps', 'must be >= 0');
  final mdrPaise = _roundDiv(amountPaise * mdrBps, 10000);
  final gstPaise = _roundDiv(mdrPaise * gstBps, 10000);
  final totalPaise = mdrPaise + gstPaise;
  return FeeBreakdown(
    feePaise: totalPaise,
    gstPaise: gstPaise,
    netPaise: amountPaise - totalPaise,
  );
}
