import 'package:test/test.dart';
import 'package:tx_recon_console_server/src/generated/recon/recon_status.dart';
import 'package:tx_recon_console_server/src/recon/fee_math.dart';
import 'package:tx_recon_console_server/src/recon/matcher.dart';

void main() {
  final fee = computeFee(100000, mdrBps: 200, gstBps: 1800); // net 97640

  ReconStatus classifyAt(
    int settledPaise, {
    int tolerancePaise = 1,
    String currency = 'INR',
    bool hasWebhook = true,
    bool duplicateSettlement = false,
  }) => classify(
    amountPaise: 100000,
    settledPaise: settledPaise,
    currency: currency,
    fee: fee,
    tolerancePaise: tolerancePaise,
    hasWebhook: hasWebhook,
    duplicateSettlement: duplicateSettlement,
  );

  test('settled within tolerance matches', () {
    expect(classifyAt(97640), ReconStatus.MATCHED);
    expect(classifyAt(97641), ReconStatus.MATCHED);
    expect(classifyAt(97639), ReconStatus.MATCHED);
  });

  test('settled outside tolerance is a fee mismatch', () {
    expect(classifyAt(97642), ReconStatus.EXCEPTION_FEE_MISMATCH);
    expect(classifyAt(97000), ReconStatus.EXCEPTION_FEE_MISMATCH);
  });

  test('zero tolerance requires an exact match', () {
    expect(classifyAt(97640, tolerancePaise: 0), ReconStatus.MATCHED);
    expect(
      classifyAt(97641, tolerancePaise: 0),
      ReconStatus.EXCEPTION_FEE_MISMATCH,
    );
  });

  test('missing webhook wins over other problems', () {
    expect(
      classifyAt(97640, hasWebhook: false),
      ReconStatus.EXCEPTION_MISSING_WEBHOOK,
    );
    expect(
      classifyAt(97640, hasWebhook: false, currency: 'USD'),
      ReconStatus.EXCEPTION_MISSING_WEBHOOK,
    );
  });

  test('duplicate settlement is reported', () {
    expect(
      classifyAt(97640, duplicateSettlement: true),
      ReconStatus.EXCEPTION_DUPLICATE_SETTLEMENT,
    );
  });

  test('non-INR currency is reported', () {
    expect(
      classifyAt(97640, currency: 'USD'),
      ReconStatus.EXCEPTION_CURRENCY_MISMATCH,
    );
  });

  test('non-positive amounts are invalid', () {
    expect(classifyAt(0), ReconStatus.EXCEPTION_INVALID);
    expect(classifyAt(-5), ReconStatus.EXCEPTION_INVALID);
  });
}
