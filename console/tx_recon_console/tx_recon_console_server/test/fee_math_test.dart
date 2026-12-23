import 'dart:convert';
import 'dart:io';

import 'package:test/test.dart';
import 'package:tx_recon_console_server/src/recon/fee_math.dart';

void main() {
  test('worked example: 100000 paise at 200 bps MDR and 18% GST', () {
    final breakdown = computeFee(100000, mdrBps: 200, gstBps: 1800);
    expect(breakdown.feePaise, 2360);
    expect(breakdown.gstPaise, 360);
    expect(breakdown.netPaise, 97640);
  });

  test('rounding never drives net negative on tiny amounts', () {
    final breakdown = computeFee(1, mdrBps: 200, gstBps: 1800);
    expect(breakdown.feePaise, 0);
    expect(breakdown.netPaise, 1);
  });

  test('rejects negative inputs', () {
    expect(
      () => computeFee(-1, mdrBps: 200, gstBps: 1800),
      throwsArgumentError,
    );
    expect(
      () => computeFee(100, mdrBps: -1, gstBps: 1800),
      throwsArgumentError,
    );
    expect(() => computeFee(100, mdrBps: 200, gstBps: -1), throwsArgumentError);
  });

  test('matches the Python fee engine on every fixture case', () {
    final raw = File('../../fixtures/fee_cases.json').readAsStringSync();
    final cases = (jsonDecode(raw) as List<dynamic>)
        .cast<Map<String, dynamic>>();
    expect(cases, isNotEmpty);
    for (final testCase in cases) {
      final breakdown = computeFee(
        testCase['amountPaise'] as int,
        mdrBps: testCase['mdrBps'] as int,
        gstBps: testCase['gstBps'] as int,
      );
      final reason = 'case $testCase';
      expect(breakdown.feePaise, testCase['feePaise'], reason: reason);
      expect(breakdown.gstPaise, testCase['gstPaise'], reason: reason);
      expect(breakdown.netPaise, testCase['netPaise'], reason: reason);
    }
  });
}
