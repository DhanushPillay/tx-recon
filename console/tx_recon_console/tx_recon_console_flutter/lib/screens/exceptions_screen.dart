// ignore: deprecated_member_use
import 'package:flutter/material.dart';
import 'package:tx_recon_console_client/tx_recon_console_client.dart';

import '../format.dart';
import '../theme.dart';
import '../widgets/page_header.dart';
import '../widgets/status_chip.dart';
import '../widgets/transaction_detail_dialog.dart';
import '../widgets/transaction_table.dart';

/// Exception queue: filter by reason, inspect a row, record an approval.
class ExceptionsScreen extends StatefulWidget {
  const ExceptionsScreen({
    super.key,
    required this.load,
    required this.approve,
    required this.loadHistory,
    this.loadCounts,
    this.initialStatus,
  });

  final Future<List<ReconTransaction>> Function({ReconStatus? status}) load;
  final Future<void> Function(String txnId, String reason) approve;
  final Future<List<ApprovalLog>> Function(String txnId) loadHistory;
  final Future<List<StatusCount>> Function()? loadCounts;
  final ReconStatus? initialStatus;

  @override
  State<ExceptionsScreen> createState() => _ExceptionsScreenState();
}

class _ExceptionsScreenState extends State<ExceptionsScreen> {
  late ReconStatus? _filter;
  late Future<List<ReconTransaction>> _future;
  List<StatusCount> _counts = const [];

  @override
  void initState() {
    super.initState();
    _filter = widget.initialStatus;
    _future = widget.load(status: _filter);
    _loadCounts();
  }

  Future<void> _loadCounts() async {
    final loader = widget.loadCounts;
    if (loader == null) return;
    try {
      final counts = await loader();
      if (mounted) setState(() => _counts = counts);
    } catch (_) {
      // Counts only annotate the filter chips; the queue still works without them.
    }
  }

  void _applyFilter(ReconStatus? status) {
    setState(() {
      _filter = status;
      _future = widget.load(status: status);
    });
  }

  void _reload() {
    setState(() {
      _future = widget.load(status: _filter);
    });
    _loadCounts();
  }

  Future<void> _refresh() async {
    final future = widget.load(status: _filter);
    setState(() => _future = future);
    try {
      await future;
    } catch (_) {
      // The FutureBuilder renders the error state.
    }
    await _loadCounts();
  }

  void _openDetail(ReconTransaction t) {
    showDialog<void>(
      context: context,
      builder: (_) => TransactionDetailDialog(
        transaction: t,
        loadHistory: widget.loadHistory,
        approve: widget.approve,
      ),
    );
  }

  @override
  Widget build(BuildContext context) {
    return RefreshIndicator(
      onRefresh: _refresh,
      child: FutureBuilder<List<ReconTransaction>>(
        future: _future,
        builder: (context, snapshot) {
          final loading = snapshot.connectionState != ConnectionState.done;
          return SingleChildScrollView(
            physics: const AlwaysScrollableScrollPhysics(),
            padding: consolePagePadding(context),
            child: Center(
              child: ConstrainedBox(
                constraints: const BoxConstraints(maxWidth: 1200),
                child: Column(
                  crossAxisAlignment: CrossAxisAlignment.start,
                  children: [
                    PageHeader(
                      title: 'Exception queue',
                      subtitle:
                          'Unmatched or suspicious settlements. Tap a row to '
                          'inspect and record a maker-checker approval.',
                      trailing: IconButton(
                        tooltip: 'Refresh',
                        onPressed: _reload,
                        icon: const Icon(Icons.refresh),
                      ),
                    ),
                    const SizedBox(height: 20),
                    Wrap(
                      spacing: 8,
                      runSpacing: 8,
                      children: _filterChips(),
                    ),
                    const SizedBox(height: 16),
                    if (loading)
                      const LoadingBlock(label: 'Loading exceptions…')
                    else if (snapshot.hasError)
                      ErrorPanel(
                        title: "Couldn't load exceptions",
                        detail: '${snapshot.error}',
                        onRetry: _reload,
                      )
                    else
                      ..._queue(context, snapshot.data ?? const []),
                  ],
                ),
              ),
            ),
          );
        },
      ),
    );
  }

  List<Widget> _filterChips() {
    final countsByStatus = {
      for (final entry in _counts) entry.status: entry.count,
    };
    final options = _counts.isNotEmpty
        ? [
            for (final entry in _counts)
              if (entry.status.name.startsWith('EXCEPTION_')) entry.status,
          ]
        : [
            for (final status in ReconStatus.values)
              if (status.name.startsWith('EXCEPTION_')) status,
          ];
    final selected = _filter;
    if (selected != null && !options.contains(selected)) {
      options.insert(0, selected);
    }
    var total = 0;
    for (final entry in _counts) {
      if (entry.status.name.startsWith('EXCEPTION_')) total += entry.count;
    }
    final hasCounts = _counts.isNotEmpty;
    return [
      _chip(
        label: hasCounts ? 'All · ${formatCount(total)}' : 'All',
        selected: _filter == null,
        onTap: () => _applyFilter(null),
      ),
      for (final status in options)
        _chip(
          label: countsByStatus[status] == null
              ? statusLabel(status)
              : '${statusLabel(status)} · ${formatCount(countsByStatus[status]!)}',
          selected: _filter == status,
          onTap: () => _applyFilter(status),
        ),
    ];
  }

  Widget _chip({
    required String label,
    required bool selected,
    required VoidCallback onTap,
  }) {
    return ChoiceChip(
      label: Text(label),
      selected: selected,
      onSelected: (_) => onTap(),
      showCheckmark: false,
      backgroundColor: ConsoleColors.surface,
      selectedColor: ConsoleColors.accent.withValues(alpha: 0.18),
      side: BorderSide(
        color: selected ? ConsoleColors.accent : ConsoleColors.border,
      ),
      labelStyle: TextStyle(
        fontSize: 13,
        fontWeight: selected ? FontWeight.w600 : FontWeight.w500,
        color: selected ? ConsoleColors.accent : ConsoleColors.textMuted,
      ),
      padding: const EdgeInsets.symmetric(horizontal: 6, vertical: 6),
      shape: RoundedRectangleBorder(borderRadius: BorderRadius.circular(8)),
    );
  }

  List<Widget> _queue(BuildContext context, List<ReconTransaction> rows) {
    final filter = _filter;
    final countLine = filter == null
        ? 'Showing ${formatCount(rows.length)} exceptions'
        : 'Showing ${formatCount(rows.length)} · ${statusLabel(filter)}';
    return [
      Padding(
        padding: const EdgeInsets.only(left: 4, bottom: 10),
        child: Text(
          countLine,
          style: const TextStyle(fontSize: 13, color: ConsoleColors.textMuted),
        ),
      ),
      TransactionTable(
        transactions: rows,
        onTap: _openDetail,
        emptyTitle: filter == null
            ? 'The queue is clear'
            : 'No ${statusLabel(filter).toLowerCase()} rows',
        emptyHint: filter == null
            ? 'Every resolved transaction matched within tolerance.'
            : 'Try another filter or choose All to see every exception.',
      ),
      if (rows.isEmpty && filter != null)
        Padding(
          padding: const EdgeInsets.only(top: 12),
          child: Center(
            child: OutlinedButton(
              onPressed: () => _applyFilter(null),
              child: const Text('Show all exceptions'),
            ),
          ),
        ),
    ];
  }
}
