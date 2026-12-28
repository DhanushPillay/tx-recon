import 'package:test/test.dart';
import 'package:tx_recon_console_server/src/agent/priority.dart';
import 'package:tx_recon_console_server/src/generated/recon/recon_status.dart';
import 'package:tx_recon_console_server/src/generated/recon/recon_transaction.dart';
import 'package:tx_recon_console_server/src/recon/console_seed.dart';
import 'package:tx_recon_console_server/src/recon/fee_math.dart';
import 'package:tx_recon_console_server/src/endpoints/recon_endpoint.dart';
import 'test_tools/serverpod_test_tools.dart';

ReconTransaction _txn(
  String id,
  ReconStatus status, {
  int amount = 100000,
  int? settled = 97640,
}) {
  return ReconTransaction(
    txnId: id,
    amountPaise: amount,
    feePaise: 2360,
    gstPaise: 360,
    netPaise: amount - 2360,
    settledPaise: settled,
    currency: 'INR',
    status: status,
    merchantId: 'm_1',
    instrumentType: 'UPI',
    isDemo: false,
  );
}

void main() {
  withServerpod('Given the console endpoints', (sessionBuilder, endpoints) {
    late int expectedNet;

    setUpAll(() {
      final rate = bundledRateCard.rateFor('UPI');
      expectedNet = computeFee(
        100000,
        mdrBps: rate.mdrBps,
        gstBps: rate.gstBps,
      ).netPaise;
    });

    test('dashboard summary reports counts', () async {
      final session = sessionBuilder.build();
      await ReconTransaction.db.insert(
        session,
        [
          _txn('dash-1', ReconStatus.MATCHED),
          _txn('dash-2', ReconStatus.EXCEPTION_FEE_MISMATCH),
        ],
      );

      final summary = await endpoints.dashboard.summary(sessionBuilder);
      expect(summary.matched, greaterThanOrEqualTo(1));
      expect(summary.exceptions, greaterThanOrEqualTo(1));
      expect(summary.matchRate, inInclusiveRange(0, 1));
    });

    test('transaction list filters, pages and details', () async {
      final session = sessionBuilder.build();
      await ReconTransaction.db.insert(
        session,
        [
          _txn('list-1', ReconStatus.MATCHED),
          _txn('list-2', ReconStatus.MATCHED),
          _txn('list-3', ReconStatus.EXCEPTION_MISSING_WEBHOOK),
        ],
      );

      final matched = await endpoints.transaction.list(
        sessionBuilder,
        status: ReconStatus.MATCHED,
        limit: 1,
        offset: 0,
      );
      expect(matched, hasLength(1));
      expect(matched.single.status, ReconStatus.MATCHED);

      final page2 = await endpoints.transaction.list(
        sessionBuilder,
        status: ReconStatus.MATCHED,
        limit: 1,
        offset: 1,
      );
      expect(page2.single.txnId, isNot(matched.single.txnId));

      final detail = await endpoints.transaction.detail(
        sessionBuilder,
        'list-3',
      );
      expect(detail?.status, ReconStatus.EXCEPTION_MISSING_WEBHOOK);
      expect(
        await endpoints.transaction.detail(sessionBuilder, 'nope'),
        isNull,
      );
    });

    test('dashboard breakdown counts rows per status, busiest first', () async {
      final session = sessionBuilder.build();
      await ReconTransaction.db.insert(session, [
        _txn('brk-1', ReconStatus.EXCEPTION_CURRENCY_MISMATCH),
        _txn('brk-2', ReconStatus.EXCEPTION_CURRENCY_MISMATCH),
      ]);

      final breakdown = await endpoints.dashboard.breakdown(sessionBuilder);
      final currency = breakdown.firstWhere(
        (c) => c.status == ReconStatus.EXCEPTION_CURRENCY_MISMATCH,
      );
      expect(currency.count, greaterThanOrEqualTo(2));
      for (var i = 1; i < breakdown.length; i++) {
        expect(
          breakdown[i - 1].count,
          greaterThanOrEqualTo(breakdown[i].count),
        );
      }
    });

    test('recentExceptions only returns exception rows', () async {
      final session = sessionBuilder.build();
      await ReconTransaction.db.insert(session, [
        _txn('rec-exc', ReconStatus.EXCEPTION_FEE_MISMATCH),
        _txn('rec-ok', ReconStatus.MATCHED),
        _txn('rec-pending', ReconStatus.PENDING_RECONCILIATION),
      ]);

      final recent = await endpoints.transaction.recentExceptions(
        sessionBuilder,
        limit: 50,
      );
      final ids = recent.map((t) => t.txnId).toList();
      expect(recent, isNotEmpty);
      expect(
        recent.every((t) => t.status.name.startsWith('EXCEPTION_')),
        isTrue,
      );
      expect(ids, contains('rec-exc'));
      expect(ids, isNot(contains('rec-ok')));
      expect(ids, isNot(contains('rec-pending')));
    });

    test('runDemo classifies uploaded settlement rows', () async {
      final session = sessionBuilder.build();
      await ReconTransaction.db.insert(session, [
        _txn('demo-ok', ReconStatus.PENDING_RECONCILIATION),
      ]);

      final csv =
          'transaction_id,settled_amount_paise,currency\n'
          'demo-ok,$expectedNet,INR\n'
          'demo-ok,$expectedNet,INR\n'
          'ghost,5000,INR\n';

      final summary = await endpoints.recon.runDemo(sessionBuilder, csv);
      expect(summary.matchRate, inInclusiveRange(0, 1));

      final matched = await ReconTransaction.db.findFirstRow(
        session,
        where: (t) => t.txnId.equals('demo-ok'),
      );
      expect(matched!.status, ReconStatus.EXCEPTION_DUPLICATE_SETTLEMENT);

      final ghost = await ReconTransaction.db.findFirstRow(
        session,
        where: (t) => t.txnId.equals('ghost'),
      );
      expect(ghost!.status, ReconStatus.EXCEPTION_MISSING_WEBHOOK);
      expect(ghost.isDemo, isTrue);
    });

    test('runDemo rejects oversized uploads', () async {
      final oversized = 'x' * (ReconEndpoint.maxUploadBytes + 1);
      expect(
        () => endpoints.recon.runDemo(sessionBuilder, oversized),
        throwsA(anything),
      );
    });

    test('approve records history and validates input', () async {
      final session = sessionBuilder.build();
      await ReconTransaction.db.insert(session, [
        _txn('appr-1', ReconStatus.EXCEPTION_FEE_MISMATCH),
      ]);

      final log = await endpoints.approval.approve(
        sessionBuilder,
        'appr-1',
        'checked bank statement',
      );
      expect(log.txnId, 'appr-1');

      final history = await endpoints.approval.history(
        sessionBuilder,
        'appr-1',
      );
      expect(history.single.reason, 'checked bank statement');

      expect(
        () => endpoints.approval.approve(sessionBuilder, 'appr-1', '  '),
        throwsA(anything),
      );
      expect(
        () => endpoints.approval.approve(sessionBuilder, 'nope', 'why'),
        throwsA(anything),
      );
    });

    test('agent priority ranks open seeded rows without writing', () async {
      final queue = await endpoints.agent.priority(sessionBuilder, limit: 5);
      expect(queue.snapshotId, 'console-seed');
      expect(queue.filter, 'OPEN');
      expect(queue.policy, consolePriorityPolicy);
      expect(queue.count, 5);
      expect(queue.cases, hasLength(5));
      expect(
        queue.cases.every((c) => c.status != ReconStatus.MATCHED),
        isTrue,
      );
      for (var i = 1; i < queue.cases.length; i++) {
        final prev = queue.cases[i - 1];
        final next = queue.cases[i];
        expect(prev.score, greaterThanOrEqualTo(next.score));
        if (prev.score == next.score) {
          expect(prev.txnId.compareTo(next.txnId), lessThan(0));
        }
      }

      final single = await endpoints.agent.priority(sessionBuilder, limit: 1);
      expect(single.count, 1);
      expect(single.cases.single.txnId, queue.cases.first.txnId);
      expect(
        () => endpoints.agent.priority(sessionBuilder, limit: 0),
        throwsArgumentError,
      );
    });
  });
}
