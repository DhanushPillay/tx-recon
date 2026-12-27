import 'package:test/test.dart';
import 'package:tx_recon_console_server/src/recon/rate_card.dart';

void main() {
  final card = RateCard.fromJson({
    'version': 'test-1',
    'defaultMdrBps': 100,
    'defaultGstBps': 1800,
    'defaultTolerancePaise': 1,
    'instruments': {
      'UPI': {'mdrBps': 200, 'gstBps': 1800, 'tolerancePaise': 2},
    },
    'merchants': {
      'm_1/UPI': {'mdrBps': 150, 'gstBps': 1800, 'tolerancePaise': 5},
    },
  });

  test('merchant override wins over instrument rate', () {
    final rate = card.rateFor('UPI', merchantId: 'm_1');
    expect(rate.mdrBps, 150);
    expect(rate.tolerancePaise, 5);
  });

  test('instrument rate applies without a merchant override', () {
    final rate = card.rateFor('UPI');
    expect(rate.mdrBps, 200);
    expect(rate.tolerancePaise, 2);
  });

  test('unknown instrument falls back to the card default', () {
    final rate = card.rateFor('WALLET');
    expect(rate.mdrBps, 100);
    expect(rate.gstBps, 1800);
    expect(rate.tolerancePaise, 1);
  });

  test('fromJsonString round-trips the bundled rate card', () {
    final parsed = RateCard.fromJsonString(
      '{"version":"v","instruments":{},"merchants":{}}',
    );
    expect(parsed.version, 'v');
    expect(parsed.rateFor('UPI').mdrBps, isNonNegative);
  });
}
