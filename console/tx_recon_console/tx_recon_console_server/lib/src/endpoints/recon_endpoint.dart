import 'dart:convert';

import 'package:serverpod/serverpod.dart';

import '../generated/protocol.dart';
import '../recon/console_seed.dart';
import '../recon/fee_math.dart';
import '../recon/matcher.dart';
import '../recon/settlement_parser.dart';

/// Runs the demo matcher over an uploaded settlement CSV.
class ReconEndpoint extends Endpoint {
  /// Upload cap, kept under the Cloud default request size of 512 KiB.
  static const maxUploadBytes = 400 * 1024;

  /// Classifies settlement rows against the stored webhooks with the same
  /// fee math as the pipeline, then upserts the results as demo rows.
  Future<DashboardSummary> runDemo(
    Session session,
    String settlementCsv,
  ) async {
    if (utf8.encode(settlementCsv).length > maxUploadBytes) {
      throw ArgumentError('settlement CSV exceeds $maxUploadBytes bytes');
    }
    await ensureSeeded(session);
    final settlementRows = parseSettlementCsv(settlementCsv);
    if (settlementRows.isEmpty) {
      return summarize(await ReconTransaction.db.find(session));
    }

    final existing = await ReconTransaction.db.find(session);
    final webhooks = {for (final row in existing) row.txnId: row};
    final seen = <String>{};
    // Last occurrence wins: a duplicate row overwrites the first with the
    // duplicate status, and Postgres cannot upsert the same key twice.
    final updates = <String, ReconTransaction>{};
    for (final settlement in settlementRows) {
      final isDuplicate = !seen.add(settlement.txnId);
      final webhook = webhooks[settlement.txnId];
      if (webhook == null) {
        updates[settlement.txnId] = ReconTransaction(
          txnId: settlement.txnId,
          amountPaise: settlement.settledPaise,
          feePaise: 0,
          gstPaise: 0,
          netPaise: settlement.settledPaise,
          settledPaise: settlement.settledPaise,
          currency: settlement.currency,
          status: ReconStatus.EXCEPTION_MISSING_WEBHOOK,
          merchantId: 'unknown',
          instrumentType: 'UPI',
          transactedAt: DateTime.now().toUtc(),
          isDemo: true,
        );
        continue;
      }
      final rate = bundledRateCard.rateFor(
        webhook.instrumentType,
        merchantId: webhook.merchantId,
      );
      final fee = computeFee(
        webhook.amountPaise,
        mdrBps: rate.mdrBps,
        gstBps: rate.gstBps,
      );
      updates[settlement.txnId] = ReconTransaction(
        txnId: webhook.txnId,
        amountPaise: webhook.amountPaise,
        feePaise: fee.feePaise,
        gstPaise: fee.gstPaise,
        netPaise: fee.netPaise,
        settledPaise: settlement.settledPaise,
        currency: settlement.currency,
        status: classify(
          amountPaise: webhook.amountPaise,
          settledPaise: settlement.settledPaise,
          currency: settlement.currency,
          fee: fee,
          tolerancePaise: rate.tolerancePaise,
          duplicateSettlement: isDuplicate,
        ),
        merchantId: webhook.merchantId,
        instrumentType: webhook.instrumentType,
        bankRefId: settlement.bankRefId ?? webhook.bankRefId,
        transactedAt: webhook.transactedAt,
        isDemo: true,
      );
    }
    await ReconTransaction.db.upsert(
      session,
      updates.values.toList(),
      conflictColumns: (t) => [t.txnId],
    );
    return summarize(await ReconTransaction.db.find(session));
  }
}
