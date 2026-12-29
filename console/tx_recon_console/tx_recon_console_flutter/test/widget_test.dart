// ignore: deprecated_member_use
import 'package:flutter/material.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:tx_recon_console/client.dart';
import 'package:tx_recon_console/format.dart';
import 'package:tx_recon_console/screens/about_screen.dart';
import 'package:tx_recon_console/screens/benchmarks_screen.dart';
import 'package:tx_recon_console/screens/dashboard_screen.dart';
import 'package:tx_recon_console/screens/demo_screen.dart';
import 'package:tx_recon_console/screens/exceptions_screen.dart';
import 'package:tx_recon_console/screens/priority_screen.dart';
import 'package:tx_recon_console/theme.dart';
import 'package:tx_recon_console/widgets/approve_dialog.dart';
import 'package:tx_recon_console/widgets/kpi_row.dart';
import 'package:tx_recon_console/widgets/status_chip.dart';
import 'package:tx_recon_console_client/tx_recon_console_client.dart';

DashboardSummary _summary() => DashboardSummary(
  matched: 3,
  exceptions: 1,
  matchRate: 0.75,
  residualPaise: 500,
);

ReconTransaction _tx(
  String id, {
  ReconStatus status = ReconStatus.EXCEPTION_FEE_MISMATCH,
  int amount = 25415,
  int fee = 599,
  int gst = 91,
  int? settled,
}) => ReconTransaction(
  txnId: id,
  amountPaise: amount,
  feePaise: fee,
  gstPaise: gst,
  netPaise: amount - fee,
  currency: 'INR',
  status: status,
  merchantId: 'merch_101',
  instrumentType: 'CREDIT_CARD',
  isDemo: false,
  settledPaise: settled,
  transactedAt: DateTime.utc(2025, 3, 25, 18, 30),
);

Widget _wrap(Widget child) => MaterialApp(
  theme: buildConsoleTheme(),
  home: Scaffold(body: child),
);

void main() {
  test('deriveCloudApiUrl maps web host to api host only', () {
    expect(
      deriveCloudApiUrl(Uri.parse('https://tx-recon.serverpod.space/')),
      'https://tx-recon.api.serverpod.space/',
    );
    expect(
      deriveCloudApiUrl(Uri.parse('https://tx.api.serverpod.space/')),
      isNull,
    );
    expect(deriveCloudApiUrl(Uri.parse('http://localhost:8082/')), isNull);
  });

  test('format helpers produce exact rupee and count strings', () {
    expect(formatPaise(97640), '976.40');
    expect(formatPaise(500), '5.00');
    expect(formatPaise(-500), '-5.00');
    expect(formatMoney(28369549), '₹2,83,695.49');
    expect(formatMoney(500), '₹5.00');
    expect(formatMoney(100000), '₹1,000.00');
    expect(formatMoney(10000000), '₹1,00,000.00');
    expect(formatCount(1858), '1,858');
    expect(formatDateTime(null), '—');
  });

  test('status labels and colours follow the pipeline vocabulary', () {
    expect(statusLabel(ReconStatus.EXCEPTION_FEE_MISMATCH), 'Fee mismatch');
    expect(
      statusLabel(ReconStatus.EXCEPTION_LATE_UNRESOLVED),
      'Late, unresolved',
    );
    expect(statusColor(ReconStatus.MATCHED), ConsoleColors.success);
    expect(
      statusColor(ReconStatus.PENDING_RECONCILIATION),
      ConsoleColors.textMuted,
    );
    expect(
      statusColor(ReconStatus.EXCEPTION_FEE_MISMATCH),
      ConsoleColors.danger,
    );
    expect(
      statusColor(ReconStatus.EXCEPTION_LATE_UNRESOLVED),
      ConsoleColors.warning,
    );
  });

  testWidgets('KPI row renders match rate, counts and Indian rupee residual', (
    tester,
  ) async {
    await tester.pumpWidget(_wrap(KpiRow(summary: _summary())));
    expect(find.text('75.0%'), findsOneWidget);
    expect(find.text('₹5.00'), findsOneWidget);
    expect(
      find.text('3 matched of 4 resolved · pending excluded'),
      findsOneWidget,
    );
  });

  testWidgets('status chip shows human labels and raw code in tooltip', (
    tester,
  ) async {
    await tester.pumpWidget(
      _wrap(
        const Column(
          children: [
            StatusChip(status: ReconStatus.MATCHED),
            StatusChip(status: ReconStatus.EXCEPTION_FEE_MISMATCH),
          ],
        ),
      ),
    );
    expect(find.text('Matched'), findsOneWidget);
    expect(find.text('Fee mismatch'), findsOneWidget);
    expect(find.byTooltip('EXCEPTION_FEE_MISMATCH'), findsOneWidget);
  });

  testWidgets('approve stays disabled until a reason is typed', (tester) async {
    await tester.pumpWidget(
      _wrap(ApproveDialog(txnId: 't1', onApprove: (_) async {})),
    );
    final button = tester.widget<FilledButton>(
      find.widgetWithText(FilledButton, 'Record approval'),
    );
    expect(button.onPressed, isNull);
    await tester.enterText(find.byType(TextField), 'checked bank statement');
    await tester.pump();
    final updated = tester.widget<FilledButton>(
      find.widgetWithText(FilledButton, 'Record approval'),
    );
    expect(updated.onPressed, isNotNull);
  });

  testWidgets('approve shows the failure inline when the server rejects', (
    tester,
  ) async {
    await tester.pumpWidget(
      _wrap(
        ApproveDialog(
          txnId: 't1',
          onApprove: (_) async => throw Exception('write denied'),
        ),
      ),
    );
    await tester.enterText(find.byType(TextField), 'checked bank statement');
    await tester.pump();
    await tester.tap(find.widgetWithText(FilledButton, 'Record approval'));
    await tester.pumpAndSettle();
    expect(find.textContaining('Approval failed'), findsOneWidget);
    expect(find.textContaining('write denied'), findsOneWidget);
  });

  testWidgets('demo run button disabled for empty CSV, enabled after input', (
    tester,
  ) async {
    await tester.pumpWidget(
      _wrap(DemoScreen(runDemo: (_) async => _summary())),
    );
    final button = tester.widget<FilledButton>(
      find.widgetWithText(FilledButton, 'Run demo'),
    );
    expect(button.onPressed, isNull);
    await tester.enterText(find.byType(TextField), 'a,b\n1,2');
    await tester.pump();
    expect(
      tester
          .widget<FilledButton>(find.widgetWithText(FilledButton, 'Run demo'))
          .onPressed,
      isNotNull,
    );
  });

  testWidgets('demo load sample fills the CSV and runs to a summary', (
    tester,
  ) async {
    await tester.pumpWidget(
      _wrap(DemoScreen(runDemo: (_) async => _summary())),
    );
    await tester.tap(find.widgetWithText(OutlinedButton, 'Load sample'));
    await tester.pump();
    final field = tester.widget<TextField>(find.byType(TextField));
    expect(field.controller!.text, sampleCsv);
    await tester.ensureVisible(find.widgetWithText(FilledButton, 'Run demo'));
    await tester.tap(find.widgetWithText(FilledButton, 'Run demo'));
    await tester.pumpAndSettle();
    expect(find.text('Run result'), findsOneWidget);
    expect(find.text('75.0%'), findsOneWidget);
    expect(find.textContaining('upserted into the queue'), findsOneWidget);
  });

  testWidgets('demo shows an error box when the server rejects the CSV', (
    tester,
  ) async {
    await tester.pumpWidget(
      _wrap(
        DemoScreen(
          runDemo: (_) async => throw Exception('missing column currency'),
        ),
      ),
    );
    await tester.enterText(find.byType(TextField), 'a,b\n1,2');
    await tester.pump();
    await tester.ensureVisible(find.widgetWithText(FilledButton, 'Run demo'));
    await tester.tap(find.widgetWithText(FilledButton, 'Run demo'));
    await tester.pumpAndSettle();
    expect(find.text("Couldn't run the demo"), findsOneWidget);
    expect(find.textContaining('missing column currency'), findsOneWidget);
  });

  testWidgets('exceptions screen filters by reason and clears the filter', (
    tester,
  ) async {
    final calls = <ReconStatus?>[];
    final feeTx = _tx('t1', status: ReconStatus.EXCEPTION_FEE_MISMATCH);
    Future<List<ReconTransaction>> load({ReconStatus? status}) async {
      calls.add(status);
      if (status == null || status == ReconStatus.EXCEPTION_FEE_MISMATCH) {
        return [feeTx];
      }
      return [];
    }

    await tester.pumpWidget(
      _wrap(
        ExceptionsScreen(
          load: load,
          approve: (_, _) async {},
          loadHistory: (_) async => [],
          loadCounts: () async => [
            StatusCount(status: ReconStatus.MATCHED, count: 5),
            StatusCount(
              status: ReconStatus.EXCEPTION_FEE_MISMATCH,
              count: 1,
            ),
            StatusCount(
              status: ReconStatus.EXCEPTION_MISSING_WEBHOOK,
              count: 2,
            ),
          ],
        ),
      ),
    );
    await tester.pumpAndSettle();
    expect(find.text('Exception queue'), findsOneWidget);
    expect(find.text('All · 3'), findsOneWidget);
    expect(find.text('Fee mismatch · 1'), findsOneWidget);
    expect(find.text('Missing webhook · 2'), findsOneWidget);
    expect(find.text('Showing 1 exceptions'), findsOneWidget);
    expect(find.text('t1'), findsOneWidget);

    await tester.tap(find.text('Missing webhook · 2'));
    await tester.pumpAndSettle();
    expect(calls.last, ReconStatus.EXCEPTION_MISSING_WEBHOOK);
    expect(find.text('No missing webhook rows'), findsOneWidget);
    expect(find.text('Show all exceptions'), findsOneWidget);

    await tester.tap(find.text('Show all exceptions'));
    await tester.pumpAndSettle();
    expect(calls.last, isNull);
    expect(find.text('t1'), findsOneWidget);
  });

  testWidgets('exception row opens detail with approval history', (
    tester,
  ) async {
    final feeTx = _tx('t1', status: ReconStatus.EXCEPTION_FEE_MISMATCH);
    await tester.pumpWidget(
      _wrap(
        ExceptionsScreen(
          load: ({status}) async => [feeTx],
          approve: (_, _) async {},
          loadHistory: (_) async => [
            ApprovalLog(
              txnId: 't1',
              reason: 'checked against bank statement',
              approvedAt: DateTime.utc(2025, 3, 26, 10),
            ),
          ],
        ),
      ),
    );
    await tester.pumpAndSettle();
    await tester.tap(find.text('t1'));
    await tester.pumpAndSettle();
    expect(find.text('Approval history'), findsOneWidget);
    expect(find.text('checked against bank statement'), findsOneWidget);
    expect(find.text('Approve…'), findsOneWidget);
    await tester.tap(find.text('Close'));
    await tester.pumpAndSettle();
    expect(find.text('Approval history'), findsNothing);
  });

  testWidgets('dashboard shows KPIs, exception mix and recent exceptions', (
    tester,
  ) async {
    final opened = <ReconStatus?>[];
    await tester.pumpWidget(
      _wrap(
        DashboardScreen(
          loadSummary: () async => _summary(),
          loadBreakdown: () async => [
            StatusCount(status: ReconStatus.MATCHED, count: 3),
            StatusCount(status: ReconStatus.EXCEPTION_FEE_MISMATCH, count: 1),
          ],
          loadRecent: () async => [
            _tx('t2', status: ReconStatus.EXCEPTION_MISSING_WEBHOOK),
          ],
          onOpenExceptions: opened.add,
        ),
      ),
    );
    await tester.pumpAndSettle();
    expect(find.text('Reconciliation overview'), findsOneWidget);
    expect(find.text('75.0%'), findsOneWidget);
    expect(find.text('Exception mix'), findsOneWidget);

    await tester.ensureVisible(find.text('Fee mismatch'));
    await tester.tap(find.text('Fee mismatch'));
    expect(opened.last, ReconStatus.EXCEPTION_FEE_MISMATCH);

    await tester.ensureVisible(find.text('View all'));
    await tester.tap(find.text('View all'));
    expect(opened.last, isNull);
    expect(opened.length, 2);
  });

  testWidgets('priority screen ranks open rows with reasons and score', (
    tester,
  ) async {
    final queue = PriorityQueue(
      snapshotId: 'console-seed',
      filter: 'OPEN',
      count: 2,
      policy: 'deterministic-priority-v1-console',
      cases: [
        PriorityCase(
          txnId: 'txn-high',
          status: ReconStatus.EXCEPTION_FEE_MISMATCH,
          score: 81,
          band: 'P2',
          confidence: 'high',
          variancePaise: 640,
          amountPaise: 100000,
          currency: 'INR',
          reasons: const [
            'status EXCEPTION_FEE_MISMATCH: +60',
            'variance 640 paise beyond tolerance: +21',
          ],
        ),
        PriorityCase(
          txnId: 'txn-low',
          status: ReconStatus.EXCEPTION_CURRENCY_MISMATCH,
          score: 73,
          band: 'P3',
          confidence: 'medium',
          variancePaise: 0,
          amountPaise: 50000,
          currency: 'INR',
          reasons: const ['status EXCEPTION_CURRENCY_MISMATCH: +70'],
        ),
      ],
    );
    await tester.pumpWidget(
      _wrap(PriorityScreen(load: () async => queue)),
    );
    await tester.pumpAndSettle();
    expect(find.text('Review priority'), findsOneWidget);
    expect(
      find.text(
        'Showing 2 open cases · OPEN · deterministic-priority-v1-console · '
        'snapshot console-seed',
      ),
      findsOneWidget,
    );
    expect(find.text('#1'), findsOneWidget);
    expect(find.text('#2'), findsOneWidget);
    expect(find.text('txn-high'), findsOneWidget);
    expect(find.text('txn-low'), findsOneWidget);
    expect(find.text('81'), findsOneWidget);
    expect(find.text('P2'), findsOneWidget);
    expect(find.text('Fee mismatch'), findsOneWidget);
    expect(find.text('Amount ₹1,000.00'), findsOneWidget);
    expect(find.text('Variance ₹6.40'), findsOneWidget);
    expect(find.text('Confidence high'), findsOneWidget);
    expect(
      find.text(
        'status EXCEPTION_FEE_MISMATCH: +60 · '
        'variance 640 paise beyond tolerance: +21',
      ),
      findsOneWidget,
    );
  });

  testWidgets('priority screen empty state explains there is nothing open', (
    tester,
  ) async {
    final queue = PriorityQueue(
      snapshotId: 'console-seed',
      filter: 'OPEN',
      count: 0,
      policy: 'deterministic-priority-v1-console',
      cases: const [],
    );
    await tester.pumpWidget(
      _wrap(PriorityScreen(load: () async => queue)),
    );
    await tester.pumpAndSettle();
    expect(find.text('No open cases to prioritize.'), findsOneWidget);
  });

  testWidgets('priority screen error state retries and recovers', (
    tester,
  ) async {
    var fail = true;
    var calls = 0;
    await tester.pumpWidget(
      _wrap(
        PriorityScreen(
          load: () async {
            calls++;
            if (fail) throw Exception('offline');
            return PriorityQueue(
              snapshotId: 'console-seed',
              filter: 'OPEN',
              count: 1,
              policy: 'deterministic-priority-v1-console',
              cases: [
                PriorityCase(
                  txnId: 'txn-recovered',
                  status: ReconStatus.EXCEPTION_MISSING_WEBHOOK,
                  score: 43,
                  band: 'P3',
                  reasons: const ['status EXCEPTION_MISSING_WEBHOOK: +40'],
                ),
              ],
            );
          },
        ),
      ),
    );
    await tester.pumpAndSettle();
    expect(find.text("Couldn't load review priority"), findsOneWidget);
    expect(find.textContaining('offline'), findsOneWidget);
    fail = false;
    await tester.tap(find.text('Retry'));
    await tester.pumpAndSettle();
    expect(calls, 2);
    expect(find.text('txn-recovered'), findsOneWidget);
  });

  testWidgets('dashboard error state retries and recovers', (tester) async {
    var fail = true;
    var summaryCalls = 0;
    await tester.pumpWidget(
      _wrap(
        DashboardScreen(
          loadSummary: () async {
            summaryCalls++;
            if (fail) throw Exception('offline');
            return _summary();
          },
          loadBreakdown: () async => const [],
          loadRecent: () async => const [],
          onOpenExceptions: (_) {},
        ),
      ),
    );
    await tester.pumpAndSettle();
    expect(find.text("Couldn't load the dashboard"), findsOneWidget);
    expect(find.textContaining('offline'), findsOneWidget);
    fail = false;
    await tester.tap(find.text('Retry'));
    await tester.pumpAndSettle();
    expect(summaryCalls, 2);
    expect(find.text('75.0%'), findsOneWidget);
  });

  testWidgets('about screen explains the project and links to source', (
    tester,
  ) async {
    await tester.pumpWidget(_wrap(const AboutScreen()));
    await tester.pump();
    expect(find.text('About tx-recon'), findsOneWidget);
    expect(find.text('The problem'), findsOneWidget);
    expect(find.text('How a payment gets reconciled'), findsOneWidget);
    expect(
      find.text('https://github.com/DhanushPillay/tx-recon'),
      findsOneWidget,
    );
    // Sections below the fold exist in the scroll view without pumping them
    // into view; scroll to the last card to prove the page is complete.
    await tester.scrollUntilVisible(
      find.text('Honest limits'),
      400,
      scrollable: find.byType(Scrollable).first,
    );
    expect(find.text('Honest limits'), findsOneWidget);
  });

  testWidgets('benchmarks screen shows diagrams and key numbers', (
    tester,
  ) async {
    await tester.pumpWidget(_wrap(const BenchmarksScreen()));
    await tester.pump();
    expect(find.text('Benchmarks'), findsOneWidget);
    expect(find.text('87.97%'), findsOneWidget);
    expect(find.text('224,237 msgs/s'), findsOneWidget);
    await tester.scrollUntilVisible(
      find.text('Iceberg MERGE time at 50% updates'),
      400,
      scrollable: find.byType(Scrollable).first,
    );
    expect(find.text('Iceberg MERGE time at 50% updates'), findsOneWidget);
  });
}
