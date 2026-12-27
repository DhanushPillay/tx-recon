import 'dart:convert';

import 'package:serverpod/serverpod.dart';

import '../generated/protocol.dart';
import 'rate_card.dart';
import 'seed_bundle.dart';

/// Rate card bundled with the server, parsed once per process.
final RateCard bundledRateCard = RateCard.fromJsonString(seedRateCardJson);

/// Seed transactions bundled with the server, parsed once per process.
final List<ReconTransaction> bundledTransactions = _parseTransactions(
  seedTransactionsJson,
);

List<ReconTransaction> _parseTransactions(String source) {
  final rows = jsonDecode(source) as List<dynamic>;
  return [
    for (final row in rows.cast<Map<String, dynamic>>())
      _transactionFromSeed(row),
  ];
}

ReconTransaction _transactionFromSeed(Map<String, dynamic> row) {
  return ReconTransaction(
    txnId: row['txnId'] as String,
    amountPaise: row['amountPaise'] as int,
    feePaise: row['feePaise'] as int,
    gstPaise: row['gstPaise'] as int,
    netPaise: row['netPaise'] as int,
    settledPaise: row['settledPaise'] as int?,
    currency: row['currency'] as String,
    status: ReconStatus.values.byName(row['status'] as String),
    merchantId: row['merchantId'] as String,
    instrumentType: row['instrumentType'] as String,
    bankRefId: row['bankRefId'] as String?,
    transactedAt: _parseTimestamp(row['transactedAt'] as String?),
    isDemo: false,
  );
}

/// Spark emits `2025-03-25 18:30:00.000 UTC`; Dart's parser wants a `T`
/// separator and a `Z` suffix.
DateTime? _parseTimestamp(String? raw) {
  if (raw == null) return null;
  var normalized = raw.trim().replaceFirst(' ', 'T');
  if (normalized.endsWith(' UTC')) {
    normalized = '${normalized.substring(0, normalized.length - 4)}Z';
  }
  return DateTime.tryParse(normalized);
}

/// Counts rows per status, busiest first, ties broken by status name.
List<StatusCount> countByStatus(Iterable<ReconTransaction> rows) {
  final counts = <ReconStatus, int>{};
  for (final row in rows) {
    counts[row.status] = (counts[row.status] ?? 0) + 1;
  }
  final result = [
    for (final entry in counts.entries)
      StatusCount(status: entry.key, count: entry.value),
  ];
  result.sort((a, b) {
    final byCount = b.count.compareTo(a.count);
    return byCount != 0 ? byCount : a.status.name.compareTo(b.status.name);
  });
  return result;
}

/// Match-rate summary over [rows], mirroring sql/questions/kpi_match_rate.sql:
/// pending rows are excluded from the denominator, and the residual sums
/// |amount - settled| across exception rows.
DashboardSummary summarize(Iterable<ReconTransaction> rows) {
  var matched = 0;
  var exceptions = 0;
  var residual = 0;
  for (final row in rows) {
    if (row.status == ReconStatus.MATCHED) {
      matched++;
    } else if (row.status.name.startsWith('EXCEPTION_')) {
      exceptions++;
      residual += (row.amountPaise - (row.settledPaise ?? 0)).abs();
    }
  }
  final resolved = matched + exceptions;
  return DashboardSummary(
    matched: matched,
    exceptions: exceptions,
    matchRate: resolved == 0 ? 0 : matched / resolved,
    residualPaise: residual,
  );
}

/// Inserts the bundled seed into an empty database. Safe to call before every
/// request: once seeded it is a single count query.
Future<void> ensureSeeded(DatabaseSession session) async {
  if (bundledTransactions.isEmpty) return;
  final count = await ReconTransaction.db.count(session);
  if (count > 0) return;
  await ReconTransaction.db.insert(
    session,
    bundledTransactions,
    ignoreConflicts: true,
  );
}
