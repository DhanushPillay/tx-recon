import 'package:test/test.dart';
import 'package:tx_recon_console_server/src/recon/settlement_parser.dart';

const _header =
    'bank_ref_id,transaction_id,settled_amount_paise,settlement_date,'
    'instrument_type,merchant_id,fee_paise,gst_paise,settlement_id,utr,'
    'currency,gross_amount_paise';

void main() {
  test('parses a full provider row', () {
    final rows = parseSettlementCsv(
      '$_header\n'
      'BR1,txn_1,97640,2026-09-04,UPI,m_1,2360,360,stl_1,utr_1,INR,100000\n',
    );
    expect(rows, hasLength(1));
    final row = rows.single;
    expect(row.txnId, 'txn_1');
    expect(row.settledPaise, 97640);
    expect(row.grossPaise, 100000);
    expect(row.currency, 'INR');
    expect(row.bankRefId, 'BR1');
  });

  test('header-only file yields no rows', () {
    expect(parseSettlementCsv(_header), isEmpty);
  });

  test('missing required column names the column', () {
    expect(
      () => parseSettlementCsv('transaction_id,currency\ntxn_1,INR\n'),
      throwsA(
        isA<FormatException>().having(
          (e) => e.message,
          'message',
          contains('settled_amount_paise'),
        ),
      ),
    );
  });

  test('decimal rupees convert exactly to paise', () {
    final rows = parseSettlementCsv(
      'transaction_id,settled_amount_paise,currency\n'
      'txn_1,976.40,INR\n',
    );
    expect(rows.single.settledPaise, 97640);
  });

  test('invalid amount reports the line number', () {
    expect(
      () => parseSettlementCsv(
        'transaction_id,settled_amount_paise,currency\ntxn_1,abc,INR\n',
      ),
      throwsA(
        isA<FormatException>().having(
          (e) => e.message,
          'message',
          contains('line 2'),
        ),
      ),
    );
  });

  test('extra columns are ignored and gross defaults to settled', () {
    final rows = parseSettlementCsv(
      'transaction_id,settled_amount_paise,currency,provider\n'
      'txn_1,100,INR,razorpay\n',
    );
    expect(rows.single.grossPaise, 100);
    expect(rows.single.bankRefId, isNull);
  });

  test('empty transaction id is rejected', () {
    expect(
      () => parseSettlementCsv(
        'transaction_id,settled_amount_paise,currency\n,100,INR\n',
      ),
      throwsA(isA<FormatException>()),
    );
  });
}
