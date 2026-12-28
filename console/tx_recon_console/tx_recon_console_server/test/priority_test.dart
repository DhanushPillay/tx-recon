import 'package:test/test.dart';
import 'package:tx_recon_console_server/src/agent/priority.dart';
import 'package:tx_recon_console_server/src/generated/recon/recon_status.dart';
import 'package:tx_recon_console_server/src/generated/recon/recon_transaction.dart';
import 'package:tx_recon_console_server/src/recon/console_seed.dart';

ReconTransaction _txn(
  String id,
  ReconStatus status, {
  int amountPaise = 100000,
  int netPaise = 97640,
  int? settledPaise = 97640,
  String instrumentType = 'UPI',
}) {
  return ReconTransaction(
    txnId: id,
    amountPaise: amountPaise,
    feePaise: 2360,
    gstPaise: 360,
    netPaise: netPaise,
    settledPaise: settledPaise,
    currency: 'INR',
    status: status,
    merchantId: 'm_1',
    instrumentType: instrumentType,
    isDemo: false,
  );
}

void main() {
  test('fee mismatch beyond tolerance scores variance points', () {
    final scored = scorePriorityCase(
      _txn(
        't1',
        ReconStatus.EXCEPTION_FEE_MISMATCH,
        settledPaise: 97000,
      ),
      bundledRateCard,
    );
    expect(scored.variancePaise, 640);
    // 60 status + 15 + min(30, 640 ~/ 100 = 6); high confidence adds 0.
    expect(scored.score, 81);
    expect(scored.band, 'P2');
    expect(scored.confidence, 'high');
    expect(scored.reasons, [
      'status EXCEPTION_FEE_MISMATCH: +60',
      'variance 640 paise beyond tolerance: +21',
    ]);
  });

  test('fee mismatch inside tolerance earns the tolerance bonus', () {
    final scored = scorePriorityCase(
      _txn(
        't1',
        ReconStatus.EXCEPTION_FEE_MISMATCH,
        settledPaise: 97639,
      ),
      bundledRateCard,
    );
    expect(scored.variancePaise, 1);
    // 60 + 10 tolerance bonus + 8 low-confidence points.
    expect(scored.score, 78);
    expect(scored.band, 'P2');
    expect(scored.confidence, 'low');
    expect(scored.reasons, [
      'status EXCEPTION_FEE_MISMATCH: +60',
      'published fee exception is within tolerance: +10',
      'dossier confidence low: +8',
    ]);
  });

  test('variance points are capped at 30', () {
    final scored = scorePriorityCase(
      _txn(
        't1',
        ReconStatus.EXCEPTION_INVALID,
        netPaise: 97640,
        settledPaise: 90000,
      ),
      bundledRateCard,
    );
    // 30 status + 15 + cap 30 + medium confidence 3 (not a fee mismatch).
    expect(scored.score, 78);
    expect(scored.confidence, 'medium');
    expect(
      scored.reasons[1],
      'variance 7640 paise beyond tolerance: +45',
    );
    expect(scored.reasons[2], 'dossier confidence medium: +3');
  });

  test('missing settlement uses status weight plus medium confidence', () {
    final reversal = scorePriorityCase(
      _txn('t1', ReconStatus.EXCEPTION_REVERSAL, settledPaise: null),
      bundledRateCard,
    );
    expect(reversal.variancePaise, isNull);
    expect(reversal.score, 68);
    expect(reversal.band, 'P2');
    expect(reversal.confidence, 'medium');
    expect(reversal.reasons, [
      'status EXCEPTION_REVERSAL: +65',
      'dossier confidence medium: +3',
    ]);

    final pending = scorePriorityCase(
      _txn('t2', ReconStatus.PENDING_RECONCILIATION, settledPaise: null),
      bundledRateCard,
    );
    expect(pending.score, 13);
    expect(pending.band, 'P4');
  });

  test('currency mismatch stays medium confidence in the console', () {
    final scored = scorePriorityCase(
      _txn('t1', ReconStatus.EXCEPTION_CURRENCY_MISMATCH),
      bundledRateCard,
    );
    expect(scored.score, 73);
    expect(scored.band, 'P2');
    expect(scored.confidence, 'medium');
    expect(scored.reasons, [
      'status EXCEPTION_CURRENCY_MISMATCH: +70',
      'dossier confidence medium: +3',
    ]);
  });

  test('buildPriorityQueue filters MATCHED, sorts and limits', () {
    final rows = [
      _txn('b', ReconStatus.EXCEPTION_FEE_MISMATCH, settledPaise: 97000),
      _txn('a', ReconStatus.EXCEPTION_FEE_MISMATCH, settledPaise: 97000),
      _txn('m', ReconStatus.MATCHED),
      _txn('z', ReconStatus.EXCEPTION_CURRENCY_MISMATCH),
      _txn('p', ReconStatus.PENDING_RECONCILIATION, settledPaise: null),
    ];
    final queue = buildPriorityQueue(rows, limit: 10);
    expect(queue.snapshotId, 'console-seed');
    expect(queue.batchDate, isNull);
    expect(queue.filter, 'OPEN');
    expect(queue.policy, consolePriorityPolicy);
    expect(queue.count, 4);
    expect(queue.cases.map((c) => c.txnId).toList(), ['a', 'b', 'z', 'p']);
    expect(queue.cases.map((c) => c.score).toList(), [81, 81, 73, 13]);

    final limited = buildPriorityQueue(rows, limit: 2);
    expect(limited.count, 2);
    expect(limited.cases.map((c) => c.txnId).toList(), ['a', 'b']);
  });

  test('buildPriorityQueue rejects non-positive limits', () {
    expect(
      () => buildPriorityQueue(const [], limit: 0),
      throwsArgumentError,
    );
  });
}
