import '../generated/recon/recon_status.dart';
import 'fee_math.dart';

/// Classifies one settlement row against the gateway record and expected fee.
///
/// Precedence: missing webhook, duplicate settlement, currency mismatch,
/// invalid amount, then fee comparison within [tolerancePaise].
ReconStatus classify({
  required int amountPaise,
  required int settledPaise,
  required String currency,
  required FeeBreakdown fee,
  required int tolerancePaise,
  bool hasWebhook = true,
  bool duplicateSettlement = false,
}) {
  if (!hasWebhook) return ReconStatus.EXCEPTION_MISSING_WEBHOOK;
  if (duplicateSettlement) return ReconStatus.EXCEPTION_DUPLICATE_SETTLEMENT;
  if (currency != 'INR') return ReconStatus.EXCEPTION_CURRENCY_MISMATCH;
  if (settledPaise <= 0 || amountPaise <= 0) {
    return ReconStatus.EXCEPTION_INVALID;
  }
  final gap = settledPaise - fee.netPaise;
  if (gap.abs() <= tolerancePaise) return ReconStatus.MATCHED;
  return ReconStatus.EXCEPTION_FEE_MISMATCH;
}
