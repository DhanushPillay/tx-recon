import '../generated/protocol.dart';
import '../recon/console_seed.dart';
import '../recon/rate_card.dart';

/// Console policy id. Mirrors `deterministic-priority-v1` status weights,
/// variance/tolerance scoring and confidence points, but reads only the
/// console row and bundled rate card: no fold bonus and no currency-conflict
/// flag exist here.
const consolePriorityPolicy = 'deterministic-priority-v1-console';

const _statusWeights = <ReconStatus, int>{
  ReconStatus.EXCEPTION_CURRENCY_MISMATCH: 70,
  ReconStatus.EXCEPTION_REVERSAL: 65,
  ReconStatus.EXCEPTION_FEE_MISMATCH: 60,
  ReconStatus.EXCEPTION_MISSING_BANK_STATEMENT: 50,
  ReconStatus.EXCEPTION_LATE_UNRESOLVED: 45,
  ReconStatus.EXCEPTION_MISSING_WEBHOOK: 40,
  ReconStatus.EXCEPTION_DUPLICATE_SETTLEMENT: 35,
  ReconStatus.EXCEPTION_DUPLICATE_WEBHOOK: 35,
  ReconStatus.EXCEPTION_INVALID: 30,
  ReconStatus.PENDING_RECONCILIATION: 10,
};

const _defaultWeight = 20;

String _band(int score) {
  if (score >= 85) return 'P1';
  if (score >= 60) return 'P2';
  if (score >= 35) return 'P3';
  return 'P4';
}

String _confidence(ReconTransaction row, bool withinTolerance) {
  final quoteAvailable =
      row.amountPaise > 0 && row.instrumentType.trim().isNotEmpty;
  final hasBoth = quoteAvailable && row.settledPaise != null;
  switch (row.status) {
    case ReconStatus.MATCHED:
      if (hasBoth) return withinTolerance ? 'high' : 'low';
      return 'medium';
    case ReconStatus.EXCEPTION_FEE_MISMATCH:
      if (hasBoth) return withinTolerance ? 'low' : 'high';
      return 'medium';
    case ReconStatus.EXCEPTION_CURRENCY_MISMATCH:
      return 'medium';
    case ReconStatus.EXCEPTION_MISSING_WEBHOOK:
    case ReconStatus.EXCEPTION_MISSING_BANK_STATEMENT:
    case ReconStatus.EXCEPTION_DUPLICATE_SETTLEMENT:
    case ReconStatus.EXCEPTION_DUPLICATE_WEBHOOK:
    case ReconStatus.EXCEPTION_INVALID:
    case ReconStatus.EXCEPTION_LATE_UNRESOLVED:
    case ReconStatus.EXCEPTION_REVERSAL:
    case ReconStatus.PENDING_RECONCILIATION:
      return 'medium';
  }
}

/// Scores one row with integer paise only. Pure and deterministic.
PriorityCase scorePriorityCase(ReconTransaction row, RateCard rateCard) {
  final base = _statusWeights[row.status] ?? _defaultWeight;
  var score = base;
  final reasons = <String>['status ${row.status.name}: +$base'];

  final variancePaise = row.settledPaise == null
      ? null
      : row.netPaise - row.settledPaise!;
  final tolerance = rateCard
      .rateFor(row.instrumentType, merchantId: row.merchantId)
      .tolerancePaise;
  final withinTolerance =
      variancePaise != null && variancePaise.abs() <= tolerance;

  if (variancePaise != null) {
    if (!withinTolerance) {
      final magnitude = variancePaise.abs();
      var points = magnitude ~/ 100;
      if (points > 30) points = 30;
      score += 15 + points;
      reasons.add(
        'variance $magnitude paise beyond tolerance: +${15 + points}',
      );
    } else if (row.status == ReconStatus.EXCEPTION_FEE_MISMATCH) {
      score += 10;
      reasons.add('published fee exception is within tolerance: +10');
    }
  }

  final confidence = _confidence(row, withinTolerance);
  final confidencePoints = switch (confidence) {
    'high' => 0,
    'medium' => 3,
    _ => 8,
  };
  if (confidencePoints > 0) {
    score += confidencePoints;
    reasons.add('dossier confidence $confidence: +$confidencePoints');
  }

  return PriorityCase(
    txnId: row.txnId,
    status: row.status,
    score: score,
    band: _band(score),
    confidence: confidence,
    variancePaise: variancePaise,
    amountPaise: row.amountPaise,
    merchantId: row.merchantId,
    instrumentType: row.instrumentType,
    currency: row.currency,
    reasons: reasons,
  );
}

/// Ranks non-MATCHED rows by descending score, ties broken by transaction id.
PriorityQueue buildPriorityQueue(
  Iterable<ReconTransaction> rows, {
  int limit = 25,
  RateCard? rateCard,
}) {
  if (limit < 1) {
    throw ArgumentError('priority limit must be positive');
  }
  final card = rateCard ?? bundledRateCard;
  final scored = [
    for (final row in rows)
      if (row.status != ReconStatus.MATCHED) scorePriorityCase(row, card),
  ];
  scored.sort((a, b) {
    final byScore = b.score.compareTo(a.score);
    return byScore != 0 ? byScore : a.txnId.compareTo(b.txnId);
  });
  final cases = scored.take(limit).toList(growable: false);
  return PriorityQueue(
    snapshotId: 'console-seed',
    batchDate: null,
    filter: 'OPEN',
    count: cases.length,
    policy: consolePriorityPolicy,
    cases: cases,
  );
}
