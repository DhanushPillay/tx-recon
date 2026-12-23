import 'dart:convert';

/// One row of a payment provider settlement file.
class SettlementRow {
  const SettlementRow({
    required this.txnId,
    required this.settledPaise,
    required this.grossPaise,
    required this.currency,
    this.bankRefId,
  });

  final String txnId;
  final int settledPaise;
  final int grossPaise;
  final String currency;
  final String? bankRefId;
}

/// Columns a settlement file must carry. Provider files have more (see the
/// 12-column pipeline header); extras are ignored.
const List<String> settlementRequiredColumns = [
  'transaction_id',
  'settled_amount_paise',
  'currency',
];

/// Parses a settlement CSV. Amounts are integer paise; a value containing a
/// decimal point is read as rupees and converted exactly ("976.40" -> 97640).
///
/// Throws [FormatException] naming the missing column or the bad line.
List<SettlementRow> parseSettlementCsv(String csv) {
  final lines = const LineSplitter()
      .convert(csv)
      .where((line) => line.trim().isNotEmpty)
      .toList();
  if (lines.isEmpty) return const [];

  final header = lines.first
      .split(',')
      .map((cell) => cell.trim().toLowerCase())
      .toList();
  final index = <String, int>{};
  for (var i = 0; i < header.length; i++) {
    index[header[i]] = i;
  }
  for (final required in settlementRequiredColumns) {
    if (!index.containsKey(required)) {
      throw FormatException(
        'settlement CSV is missing required column "$required"',
      );
    }
  }

  final rows = <SettlementRow>[];
  for (var lineNo = 2; lineNo <= lines.length; lineNo++) {
    final cells = lines[lineNo - 1]
        .split(',')
        .map((cell) => cell.trim())
        .toList();
    String cell(String column) =>
        index.containsKey(column) && index[column]! < cells.length
        ? cells[index[column]!]
        : '';

    final txnId = cell('transaction_id');
    if (txnId.isEmpty) {
      throw FormatException('line $lineNo: column "transaction_id" is empty');
    }
    final settledPaise = _parsePaise(
      cell('settled_amount_paise'),
      column: 'settled_amount_paise',
      lineNo: lineNo,
    );
    final grossRaw = cell('gross_amount_paise');
    final grossPaise = grossRaw.isEmpty
        ? settledPaise
        : _parsePaise(grossRaw, column: 'gross_amount_paise', lineNo: lineNo);
    final bankRefId = cell('bank_ref_id');
    rows.add(
      SettlementRow(
        txnId: txnId,
        settledPaise: settledPaise,
        grossPaise: grossPaise,
        currency: cell('currency').toUpperCase(),
        bankRefId: bankRefId.isEmpty ? null : bankRefId,
      ),
    );
  }
  return rows;
}

int _parsePaise(String raw, {required String column, required int lineNo}) {
  final value = raw.trim();
  final parsed = value.contains('.')
      ? _rupeesToPaise(value)
      : int.tryParse(value);
  if (parsed == null) {
    throw FormatException(
      'line $lineNo: column "$column" is not a valid amount: "$value"',
    );
  }
  return parsed;
}

int? _rupeesToPaise(String value) {
  final parts = value.split('.');
  if (parts.length != 2 || parts[1].length > 2) return null;
  final rupees = int.tryParse(parts[0]);
  final paise = int.tryParse(parts[1].padRight(2, '0'));
  if (rupees == null || paise == null) return null;
  return rupees * 100 + paise;
}
