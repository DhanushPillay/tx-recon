// ignore: deprecated_member_use
import 'package:flutter/material.dart';
import 'package:tx_recon_console_client/tx_recon_console_client.dart';

import '../format.dart';
import '../theme.dart';
import 'approve_dialog.dart';
import 'status_chip.dart';

/// Full breakdown of one reconciled transaction plus its approval history.
class TransactionDetailDialog extends StatefulWidget {
  const TransactionDetailDialog({
    super.key,
    required this.transaction,
    required this.loadHistory,
    required this.approve,
  });

  final ReconTransaction transaction;
  final Future<List<ApprovalLog>> Function(String txnId) loadHistory;
  final Future<void> Function(String txnId, String reason) approve;

  @override
  State<TransactionDetailDialog> createState() =>
      _TransactionDetailDialogState();
}

class _TransactionDetailDialogState extends State<TransactionDetailDialog> {
  late Future<List<ApprovalLog>> _history;

  @override
  void initState() {
    super.initState();
    _history = widget.loadHistory(widget.transaction.txnId);
  }

  void _reloadHistory() {
    setState(() {
      _history = widget.loadHistory(widget.transaction.txnId);
    });
  }

  Future<void> _approve() async {
    final recorded = await showDialog<bool>(
      context: context,
      builder: (_) => ApproveDialog(
        txnId: widget.transaction.txnId,
        onApprove: (reason) => widget.approve(widget.transaction.txnId, reason),
      ),
    );
    if (recorded == true && mounted) {
      _reloadHistory();
      ScaffoldMessenger.of(
        context,
      ).showSnackBar(const SnackBar(content: Text('Approval recorded')));
    }
  }

  @override
  Widget build(BuildContext context) {
    final t = widget.transaction;
    return AlertDialog(
      insetPadding: const EdgeInsets.symmetric(horizontal: 24, vertical: 24),
      titlePadding: const EdgeInsets.fromLTRB(24, 20, 24, 0),
      contentPadding: const EdgeInsets.fromLTRB(24, 16, 24, 8),
      title: Row(
        children: [
          Expanded(
            child: Column(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                Text(
                  t.txnId,
                  style: const TextStyle(
                    fontSize: 18,
                    fontWeight: FontWeight.w700,
                  ),
                ),
                const SizedBox(height: 2),
                Text(
                  formatDateTime(t.transactedAt),
                  style: const TextStyle(
                    fontSize: 12,
                    color: ConsoleColors.textMuted,
                  ),
                ),
              ],
            ),
          ),
          const SizedBox(width: 8),
          StatusChip(status: t.status),
        ],
      ),
      content: SizedBox(
        width: 520,
        child: SingleChildScrollView(
          child: Column(
            mainAxisSize: MainAxisSize.min,
            crossAxisAlignment: CrossAxisAlignment.start,
            children: [
              _AmountPanel(txn: t),
              const SizedBox(height: 18),
              _MetaGrid(txn: t),
              const SizedBox(height: 18),
              const Text(
                'Approval history',
                style: TextStyle(fontSize: 14, fontWeight: FontWeight.w600),
              ),
              const SizedBox(height: 8),
              FutureBuilder<List<ApprovalLog>>(
                future: _history,
                builder: (context, snapshot) {
                  if (snapshot.connectionState != ConnectionState.done) {
                    return const Padding(
                      padding: EdgeInsets.symmetric(vertical: 12),
                      child: SizedBox(
                        width: 18,
                        height: 18,
                        child: CircularProgressIndicator(strokeWidth: 2),
                      ),
                    );
                  }
                  if (snapshot.hasError) {
                    return Text(
                      'Could not load approvals: ${snapshot.error}',
                      style: const TextStyle(
                        fontSize: 13,
                        color: ConsoleColors.danger,
                      ),
                    );
                  }
                  final logs = snapshot.data ?? const <ApprovalLog>[];
                  if (logs.isEmpty) {
                    return const Text(
                      'No approvals recorded yet.',
                      style: TextStyle(
                        fontSize: 13,
                        color: ConsoleColors.textMuted,
                      ),
                    );
                  }
                  return Column(
                    children: [for (final log in logs) _ApprovalRow(log: log)],
                  );
                },
              ),
            ],
          ),
        ),
      ),
      actions: [
        TextButton(
          onPressed: () => Navigator.of(context).pop(),
          child: const Text('Close'),
        ),
        FilledButton(onPressed: _approve, child: const Text('Approve…')),
      ],
    );
  }
}

class _AmountPanel extends StatelessWidget {
  const _AmountPanel({required this.txn});

  final ReconTransaction txn;

  @override
  Widget build(BuildContext context) {
    final settled = txn.settledPaise;
    final mdrPaise = txn.feePaise - txn.gstPaise;
    String diffText;
    Color diffColor;
    if (settled == null) {
      diffText = 'No settled amount recorded for this transaction.';
      diffColor = ConsoleColors.textMuted;
    } else {
      final diff = settled - txn.netPaise;
      if (diff == 0) {
        diffText = 'Settled exactly matches expected net.';
        diffColor = ConsoleColors.success;
      } else {
        final direction = diff > 0 ? 'above' : 'below';
        diffText =
            'Settled is ${formatMoney(diff.abs())} $direction expected net.';
        diffColor = ConsoleColors.danger;
      }
    }
    return Container(
      width: double.infinity,
      padding: const EdgeInsets.all(16),
      decoration: BoxDecoration(
        color: ConsoleColors.surfaceRaised,
        borderRadius: BorderRadius.circular(10),
        border: Border.all(color: ConsoleColors.border),
      ),
      child: Column(
        crossAxisAlignment: CrossAxisAlignment.start,
        children: [
          Wrap(
            spacing: 28,
            runSpacing: 14,
            children: [
              _Figure(label: 'Amount', value: formatMoney(txn.amountPaise)),
              _Figure(
                label: 'Fee (MDR + GST)',
                value: formatMoney(txn.feePaise),
                caption:
                    'MDR ${formatMoney(mdrPaise)} + GST ${formatMoney(txn.gstPaise)}',
              ),
              _Figure(label: 'Expected net', value: formatMoney(txn.netPaise)),
              _Figure(
                label: 'Settled',
                value: settled == null ? '—' : formatMoney(settled),
                muted: settled == null,
              ),
            ],
          ),
          const SizedBox(height: 14),
          Text(
            diffText,
            style: TextStyle(fontSize: 12.5, color: diffColor, height: 1.35),
          ),
        ],
      ),
    );
  }
}

class _Figure extends StatelessWidget {
  const _Figure({
    required this.label,
    required this.value,
    this.caption,
    this.muted = false,
  });

  final String label;
  final String value;
  final String? caption;
  final bool muted;

  @override
  Widget build(BuildContext context) {
    return Column(
      crossAxisAlignment: CrossAxisAlignment.start,
      mainAxisSize: MainAxisSize.min,
      children: [
        Text(
          label,
          style: const TextStyle(
            fontSize: 11,
            fontWeight: FontWeight.w600,
            color: ConsoleColors.textMuted,
          ),
        ),
        const SizedBox(height: 4),
        Text(
          value,
          style: TextStyle(
            fontSize: 17,
            fontWeight: FontWeight.w700,
            color: muted ? ConsoleColors.textMuted : ConsoleColors.text,
            fontFeatures: const [FontFeature.tabularFigures()],
          ),
        ),
        if (caption != null) ...[
          const SizedBox(height: 2),
          Text(
            caption!,
            style: const TextStyle(
              fontSize: 11,
              color: ConsoleColors.textMuted,
            ),
          ),
        ],
      ],
    );
  }
}

class _MetaGrid extends StatelessWidget {
  const _MetaGrid({required this.txn});

  final ReconTransaction txn;

  @override
  Widget build(BuildContext context) {
    return Wrap(
      spacing: 24,
      runSpacing: 12,
      children: [
        _Meta(label: 'Merchant', value: txn.merchantId),
        _Meta(label: 'Instrument', value: txn.instrumentType),
        _Meta(label: 'Bank reference', value: txn.bankRefId ?? '—'),
        _Meta(label: 'Currency', value: txn.currency),
        _Meta(
          label: 'Row origin',
          value: txn.isDemo ? 'Demo upload' : 'Seeded pipeline run',
        ),
      ],
    );
  }
}

class _Meta extends StatelessWidget {
  const _Meta({required this.label, required this.value});

  final String label;
  final String value;

  @override
  Widget build(BuildContext context) {
    return SizedBox(
      width: 228,
      child: Column(
        crossAxisAlignment: CrossAxisAlignment.start,
        children: [
          Text(
            label,
            style: const TextStyle(
              fontSize: 11,
              fontWeight: FontWeight.w600,
              color: ConsoleColors.textMuted,
            ),
          ),
          const SizedBox(height: 2),
          Text(
            value,
            overflow: TextOverflow.ellipsis,
            style: const TextStyle(fontSize: 13),
          ),
        ],
      ),
    );
  }
}

class _ApprovalRow extends StatelessWidget {
  const _ApprovalRow({required this.log});

  final ApprovalLog log;

  @override
  Widget build(BuildContext context) {
    return Container(
      width: double.infinity,
      margin: const EdgeInsets.only(bottom: 8),
      padding: const EdgeInsets.all(12),
      decoration: BoxDecoration(
        color: ConsoleColors.surfaceRaised,
        borderRadius: BorderRadius.circular(8),
      ),
      child: Column(
        crossAxisAlignment: CrossAxisAlignment.start,
        children: [
          Text(log.reason, style: const TextStyle(fontSize: 13, height: 1.35)),
          const SizedBox(height: 4),
          Text(
            formatDateTime(log.approvedAt),
            style: const TextStyle(
              fontSize: 11,
              color: ConsoleColors.textMuted,
            ),
          ),
        ],
      ),
    );
  }
}
