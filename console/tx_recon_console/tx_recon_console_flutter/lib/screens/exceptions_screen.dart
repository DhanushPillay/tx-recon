// ignore: deprecated_member_use
import 'package:flutter/material.dart';
import 'package:tx_recon_console_client/tx_recon_console_client.dart';

import '../widgets/approve_dialog.dart';
import '../widgets/kpi_row.dart';
import '../widgets/status_chip.dart';
import '../widgets/transaction_table.dart';

/// Filterable exception queue with maker-checker approval on tap.
class ExceptionsScreen extends StatefulWidget {
  const ExceptionsScreen({
    super.key,
    required this.load,
    required this.approve,
    required this.loadHistory,
  });

  final Future<List<ReconTransaction>> Function({ReconStatus? status}) load;
  final Future<void> Function(String txnId, String reason) approve;
  final Future<List<ApprovalLog>> Function(String txnId) loadHistory;

  @override
  State<ExceptionsScreen> createState() => _ExceptionsScreenState();
}

class _ExceptionsScreenState extends State<ExceptionsScreen> {
  ReconStatus? _filter;
  late Future<List<ReconTransaction>> _future;

  @override
  void initState() {
    super.initState();
    _future = widget.load(status: _filter);
  }

  void _applyFilter(ReconStatus? status) {
    setState(() {
      _filter = status;
      _future = widget.load(status: status);
    });
  }

  Future<void> _openDetail(ReconTransaction t) async {
    final history = await widget.loadHistory(t.txnId);
    if (!mounted) return;
    await showDialog<void>(
      context: context,
      builder: (context) => AlertDialog(
        title: Text(t.txnId),
        content: SizedBox(
          width: 420,
          child: Column(
            mainAxisSize: MainAxisSize.min,
            crossAxisAlignment: CrossAxisAlignment.start,
            children: [
              StatusChip(status: t.status),
              const SizedBox(height: 12),
              Text('Amount: Rs ${formatPaise(t.amountPaise)}'),
              Text(
                'Settled: ${t.settledPaise == null ? '-' : 'Rs ${formatPaise(t.settledPaise!)}'}',
              ),
              Text('Fee (MDR+GST): Rs ${formatPaise(t.feePaise)}'),
              Text('Net expected: Rs ${formatPaise(t.netPaise)}'),
              Text(
                'Merchant: ${t.merchantId}  Instrument: ${t.instrumentType}',
              ),
              const SizedBox(height: 12),
              Text(
                'Approvals: ${history.length}',
                style: Theme.of(context).textTheme.titleSmall,
              ),
              for (final log in history) Text('- ${log.reason}'),
            ],
          ),
        ),
        actions: [
          TextButton(
            onPressed: () => Navigator.of(context).pop(),
            child: const Text('Close'),
          ),
          FilledButton(
            onPressed: () async {
              await showDialog<void>(
                context: context,
                builder: (_) => ApproveDialog(
                  txnId: t.txnId,
                  onApprove: (reason) => widget.approve(t.txnId, reason),
                ),
              );
              if (context.mounted) Navigator.of(context).pop();
            },
            child: const Text('Approve'),
          ),
        ],
      ),
    );
  }

  @override
  Widget build(BuildContext context) {
    return Column(
      crossAxisAlignment: CrossAxisAlignment.start,
      children: [
        Padding(
          padding: const EdgeInsets.fromLTRB(16, 16, 16, 8),
          child: Wrap(
            spacing: 8,
            children: [
              ChoiceChip(
                label: const Text('All'),
                selected: _filter == null,
                onSelected: (_) => _applyFilter(null),
              ),
              for (final s in ReconStatus.values)
                if (s.name.startsWith('EXCEPTION_'))
                  ChoiceChip(
                    label: Text(s.name.replaceFirst('EXCEPTION_', '')),
                    selected: _filter == s,
                    onSelected: (_) => _applyFilter(s),
                  ),
            ],
          ),
        ),
        Expanded(
          child: FutureBuilder<List<ReconTransaction>>(
            future: _future,
            builder: (context, snapshot) {
              if (snapshot.connectionState != ConnectionState.done) {
                return const Center(child: CircularProgressIndicator());
              }
              if (snapshot.hasError) {
                return Center(child: Text('Load failed: ${snapshot.error}'));
              }
              return TransactionTable(
                transactions: snapshot.data ?? const [],
                onTap: _openDetail,
              );
            },
          ),
        ),
      ],
    );
  }
}
