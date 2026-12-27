// ignore: deprecated_member_use
import 'package:flutter/material.dart';
import 'package:tx_recon_console_client/tx_recon_console_client.dart';

import '../format.dart';
import '../theme.dart';
import '../widgets/kpi_row.dart';
import '../widgets/page_header.dart';
import '../widgets/status_chip.dart';
import '../widgets/transaction_table.dart';

/// Overview: match rate first, exception mix by reason, latest exceptions.
class DashboardScreen extends StatefulWidget {
  const DashboardScreen({
    super.key,
    required this.loadSummary,
    required this.loadBreakdown,
    required this.loadRecent,
    required this.onOpenExceptions,
  });

  final Future<DashboardSummary> Function() loadSummary;
  final Future<List<StatusCount>> Function() loadBreakdown;
  final Future<List<ReconTransaction>> Function() loadRecent;
  final void Function(ReconStatus? status) onOpenExceptions;

  @override
  State<DashboardScreen> createState() => _DashboardScreenState();
}

class _DashboardScreenState extends State<DashboardScreen> {
  DashboardSummary? _summary;
  List<StatusCount> _breakdown = const [];
  List<ReconTransaction> _recent = const [];
  String? _error;
  bool _loading = true;

  @override
  void initState() {
    super.initState();
    _load();
  }

  Future<void> _load() async {
    setState(() {
      _loading = true;
      _error = null;
    });
    try {
      final results = await Future.wait([
        widget.loadSummary(),
        widget.loadBreakdown(),
        widget.loadRecent(),
      ]);
      if (!mounted) return;
      setState(() {
        _summary = results[0] as DashboardSummary;
        _breakdown = results[1] as List<StatusCount>;
        _recent = results[2] as List<ReconTransaction>;
        _loading = false;
      });
    } catch (e) {
      if (!mounted) return;
      setState(() {
        _error = '$e';
        _loading = false;
      });
    }
  }

  @override
  Widget build(BuildContext context) {
    if (_loading && _summary == null) {
      return const Center(
        child: LoadingBlock(label: 'Loading reconciliation summary…'),
      );
    }
    if (_error != null && _summary == null) {
      return Center(
        child: Padding(
          padding: const EdgeInsets.all(24),
          child: ErrorPanel(
            title: "Couldn't load the dashboard",
            detail: _error!,
            onRetry: _load,
          ),
        ),
      );
    }
    final summary = _summary!;
    return RefreshIndicator(
      onRefresh: _load,
      child: SingleChildScrollView(
        physics: const AlwaysScrollableScrollPhysics(),
        padding: consolePagePadding(context),
        child: Center(
          child: ConstrainedBox(
            constraints: const BoxConstraints(maxWidth: 1200),
            child: Column(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                PageHeader(
                  title: 'Reconciliation overview',
                  subtitle:
                      'Gateway webhooks × provider settlement files × bank '
                      'statements, matched in integer paise.',
                  trailing: IconButton(
                    tooltip: 'Refresh',
                    onPressed: _loading ? null : _load,
                    icon: const Icon(Icons.refresh),
                  ),
                ),
                const SizedBox(height: 24),
                KpiRow(summary: summary),
                const SizedBox(height: 24),
                _BreakdownCard(
                  breakdown: _breakdown,
                  onSelect: widget.onOpenExceptions,
                ),
                const SizedBox(height: 24),
                _RecentCard(
                  recent: _recent,
                  onViewAll: () => widget.onOpenExceptions(null),
                  onTap: (t) => widget.onOpenExceptions(t.status),
                ),
              ],
            ),
          ),
        ),
      ),
    );
  }
}

class _BreakdownCard extends StatelessWidget {
  const _BreakdownCard({required this.breakdown, required this.onSelect});

  final List<StatusCount> breakdown;
  final void Function(ReconStatus status) onSelect;

  @override
  Widget build(BuildContext context) {
    final exceptions = [
      for (final entry in breakdown)
        if (entry.status.name.startsWith('EXCEPTION_')) entry,
    ];
    var maxCount = 0;
    for (final entry in exceptions) {
      if (entry.count > maxCount) maxCount = entry.count;
    }
    return Card(
      child: Padding(
        padding: const EdgeInsets.all(20),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.start,
          children: [
            Row(
              children: [
                const Expanded(
                  child: Text(
                    'Exception mix',
                    style: TextStyle(fontSize: 16, fontWeight: FontWeight.w600),
                  ),
                ),
                if (exceptions.isNotEmpty)
                  const Text(
                    'Click a reason to filter the queue',
                    style: TextStyle(
                      fontSize: 12,
                      color: ConsoleColors.textMuted,
                    ),
                  ),
              ],
            ),
            const SizedBox(height: 8),
            if (exceptions.isEmpty)
              const Padding(
                padding: EdgeInsets.symmetric(vertical: 12),
                child: Text(
                  'No open exceptions — every resolved transaction matched.',
                  style: TextStyle(
                    fontSize: 13,
                    color: ConsoleColors.textMuted,
                  ),
                ),
              )
            else
              for (final entry in exceptions)
                _BreakdownRow(
                  entry: entry,
                  maxCount: maxCount,
                  onTap: () => onSelect(entry.status),
                ),
          ],
        ),
      ),
    );
  }
}

class _BreakdownRow extends StatelessWidget {
  const _BreakdownRow({
    required this.entry,
    required this.maxCount,
    required this.onTap,
  });

  final StatusCount entry;
  final int maxCount;
  final VoidCallback onTap;

  @override
  Widget build(BuildContext context) {
    final color = statusColor(entry.status);
    return Material(
      color: Colors.transparent,
      child: InkWell(
        borderRadius: BorderRadius.circular(8),
        hoverColor: ConsoleColors.surfaceRaised,
        onTap: onTap,
        child: Padding(
          padding: const EdgeInsets.symmetric(horizontal: 8, vertical: 8),
          child: Row(
            children: [
              ConstrainedBox(
                constraints: const BoxConstraints(maxWidth: 200),
                child: StatusChip(status: entry.status),
              ),
              const SizedBox(width: 14),
              Expanded(
                child: SizedBox(
                  height: 8,
                  child: LayoutBuilder(
                    builder: (context, constraints) {
                      final fraction = maxCount == 0
                          ? 0.0
                          : entry.count / maxCount;
                      return Align(
                        alignment: Alignment.centerLeft,
                        child: Container(
                          width: constraints.maxWidth * fraction,
                          height: 8,
                          decoration: BoxDecoration(
                            color: color.withValues(alpha: 0.75),
                            borderRadius: BorderRadius.circular(4),
                          ),
                        ),
                      );
                    },
                  ),
                ),
              ),
              const SizedBox(width: 12),
              SizedBox(
                width: 52,
                child: Text(
                  formatCount(entry.count),
                  textAlign: TextAlign.right,
                  style: const TextStyle(
                    fontSize: 13,
                    fontWeight: FontWeight.w600,
                  ),
                ),
              ),
              const SizedBox(width: 4),
              const Icon(
                Icons.chevron_right,
                size: 18,
                color: ConsoleColors.textMuted,
              ),
            ],
          ),
        ),
      ),
    );
  }
}

class _RecentCard extends StatelessWidget {
  const _RecentCard({
    required this.recent,
    required this.onViewAll,
    required this.onTap,
  });

  final List<ReconTransaction> recent;
  final VoidCallback onViewAll;
  final void Function(ReconTransaction) onTap;

  @override
  Widget build(BuildContext context) {
    return Card(
      child: Padding(
        padding: const EdgeInsets.all(20),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.start,
          children: [
            Row(
              children: [
                const Expanded(
                  child: Text(
                    'Latest exceptions',
                    style: TextStyle(fontSize: 16, fontWeight: FontWeight.w600),
                  ),
                ),
                TextButton(
                  onPressed: onViewAll,
                  child: const Text('View all'),
                ),
              ],
            ),
            const SizedBox(height: 12),
            TransactionTable(
              transactions: recent,
              onTap: onTap,
              emptyTitle: 'No exceptions',
              emptyHint: 'Every resolved transaction matched within tolerance.',
            ),
          ],
        ),
      ),
    );
  }
}
