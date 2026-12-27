import 'package:test/test.dart';
import 'package:tx_recon_console_server/src/generated/recon/recon_status.dart';
import 'package:tx_recon_console_server/src/generated/recon/recon_transaction.dart';
import 'package:tx_recon_console_server/src/recon/console_seed.dart';

ReconTransaction _txn(String id, ReconStatus status, {int settled = 97640}) {
  return ReconTransaction(
    txnId: id,
    amountPaise: 100000,
    feePaise: 2360,
    gstPaise: 360,
    netPaise: 97640,
    settledPaise: settled,
    currency: 'INR',
    status: status,
    merchantId: 'm_1',
    instrumentType: 'UPI',
    isDemo: false,
  );
}

void main() {
  test('summarize counts matched against exceptions', () {
    final summary = summarize([
      _txn('a', ReconStatus.MATCHED),
      _txn('b', ReconStatus.EXCEPTION_FEE_MISMATCH, settled: 97000),
      _txn('c', ReconStatus.EXCEPTION_MISSING_BANK_STATEMENT),
      _txn('d', ReconStatus.PENDING_RECONCILIATION),
    ]);
    expect(summary.matched, 1);
    expect(summary.exceptions, 2);
    expect(summary.matchRate, closeTo(1 / 3, 1e-9));
    // b: |100000-97000| = 3000; c: |100000-97640| = 2360.
    expect(summary.residualPaise, 5360);
  });

  test('summarize of an empty set is all zeros', () {
    final summary = summarize([]);
    expect(summary.matched, 0);
    expect(summary.exceptions, 0);
    expect(summary.matchRate, 0);
    expect(summary.residualPaise, 0);
  });

  test('bundled rate card parses', () {
    expect(bundledRateCard.version, isNotEmpty);
    expect(bundledRateCard.rateFor('UPI').mdrBps, isNonNegative);
  });

  test('bundled seed timestamps parse to real dates', () {
    expect(bundledTransactions, isNotEmpty);
    expect(bundledTransactions.every((t) => t.transactedAt != null), isTrue);
  });

  test('countByStatus sorts busiest first and breaks ties by name', () {
    final counts = countByStatus([
      _txn('a', ReconStatus.MATCHED),
      _txn('b', ReconStatus.EXCEPTION_FEE_MISMATCH),
      _txn('c', ReconStatus.EXCEPTION_FEE_MISMATCH),
      _txn('d', ReconStatus.PENDING_RECONCILIATION),
      _txn('e', ReconStatus.EXCEPTION_FEE_MISMATCH),
      _txn('f', ReconStatus.PENDING_RECONCILIATION),
    ]);
    expect(counts.map((c) => c.status).toList(), [
      ReconStatus.EXCEPTION_FEE_MISMATCH,
      ReconStatus.PENDING_RECONCILIATION,
      ReconStatus.MATCHED,
    ]);
    expect(counts.map((c) => c.count).toList(), [3, 2, 1]);

    final tie = countByStatus([
      _txn('g', ReconStatus.MATCHED),
      _txn('h', ReconStatus.EXCEPTION_FEE_MISMATCH),
    ]);
    expect(tie.map((c) => c.status.name).toList(), [
      'EXCEPTION_FEE_MISMATCH',
      'MATCHED',
    ]);
  });
}
