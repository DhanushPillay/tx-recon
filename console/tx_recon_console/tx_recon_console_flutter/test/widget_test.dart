// ignore: deprecated_member_use
import 'package:flutter/material.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:tx_recon_console/client.dart';
import 'package:tx_recon_console/screens/demo_screen.dart';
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

  testWidgets('KPI row renders match rate and residual', (tester) async {
    await tester.pumpWidget(
      MaterialApp(
        home: Scaffold(body: KpiRow(summary: _summary())),
      ),
    );
    expect(find.text('75.0%'), findsOneWidget);
    expect(find.text('5.00'), findsOneWidget);
  });

  testWidgets('status chip colours exceptions red and matches green', (
    tester,
  ) async {
    await tester.pumpWidget(
      const MaterialApp(
        home: Scaffold(
          body: Column(
            children: [
              StatusChip(status: ReconStatus.MATCHED),
              StatusChip(status: ReconStatus.EXCEPTION_FEE_MISMATCH),
            ],
          ),
        ),
      ),
    );
    expect(find.text('MATCHED'), findsOneWidget);
    expect(find.text('EXCEPTION_FEE_MISMATCH'), findsOneWidget);
    expect(statusColor(ReconStatus.MATCHED), Colors.green);
    expect(statusColor(ReconStatus.EXCEPTION_FEE_MISMATCH), Colors.red);
  });

  testWidgets('approve stays disabled until a reason is typed', (tester) async {
    await tester.pumpWidget(
      MaterialApp(
        home: Scaffold(
          body: ApproveDialog(txnId: 't1', onApprove: (_) async {}),
        ),
      ),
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

  testWidgets('demo run button disabled for empty CSV', (tester) async {
    await tester.pumpWidget(
      MaterialApp(
        home: Scaffold(body: DemoScreen(runDemo: (_) async => _summary())),
      ),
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
}
