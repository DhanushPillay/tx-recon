// ignore: deprecated_member_use
import 'package:flutter/material.dart';
import 'package:tx_recon_console_client/tx_recon_console_client.dart';

import '../format.dart';
import '../theme.dart';
import '../widgets/page_header.dart';
import '../widgets/status_chip.dart';

/// Advisory review order for non-MATCHED console rows. Read-only: it computes
/// a deterministic score and never changes a transaction status.
class PriorityScreen extends StatefulWidget {
  const PriorityScreen({super.key, required this.load});

  final Future<PriorityQueue> Function() load;

  @override
  State<PriorityScreen> createState() => _PriorityScreenState();
}

class _PriorityScreenState extends State<PriorityScreen> {
  PriorityQueue? _queue;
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
      final queue = await widget.load();
      if (!mounted) return;
      setState(() {
        _queue = queue;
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
    if (_loading && _queue == null) {
      return const Center(
        child: LoadingBlock(label: 'Ranking open cases…'),
      );
    }
    if (_error != null && _queue == null) {
      return Center(
        child: Padding(
          padding: const EdgeInsets.all(24),
          child: ErrorPanel(
            title: "Couldn't load review priority",
            detail: _error!,
            onRetry: _load,
          ),
        ),
      );
    }
    final queue = _queue!;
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
                  title: 'Review priority',
                  subtitle:
                      'Advisory ordering of open console rows by deterministic '
                      'status, variance and confidence points. No status or '
                      'money value is changed.',
                  trailing: IconButton(
                    tooltip: 'Refresh',
                    onPressed: _loading ? null : _load,
                    icon: const Icon(Icons.refresh),
                  ),
                ),
                const SizedBox(height: 16),
                _PolicyNote(queue: queue),
                const SizedBox(height: 16),
                if (queue.cases.isEmpty)
                  const Card(
                    child: Padding(
                      padding: EdgeInsets.all(20),
                      child: Text(
                        'No open cases to prioritize.',
                        style: TextStyle(
                          fontSize: 13,
                          color: ConsoleColors.textMuted,
                        ),
                      ),
                    ),
                  )
                else
                  for (var i = 0; i < queue.cases.length; i++) ...[
                    _PriorityCard(rank: i + 1, item: queue.cases[i]),
                    if (i != queue.cases.length - 1) const SizedBox(height: 10),
                  ],
              ],
            ),
          ),
        ),
      ),
    );
  }
}

class _PolicyNote extends StatelessWidget {
  const _PolicyNote({required this.queue});

  final PriorityQueue queue;

  @override
  Widget build(BuildContext context) {
    return Container(
      width: double.infinity,
      padding: const EdgeInsets.symmetric(horizontal: 14, vertical: 12),
      decoration: BoxDecoration(
        color: ConsoleColors.surface,
        borderRadius: BorderRadius.circular(10),
        border: Border.all(color: ConsoleColors.border),
      ),
      child: Text(
        'Showing ${queue.count} open cases · ${queue.filter} · '
        '${queue.policy} · snapshot ${queue.snapshotId}',
        style: const TextStyle(fontSize: 12, color: ConsoleColors.textMuted),
      ),
    );
  }
}

class _PriorityCard extends StatelessWidget {
  const _PriorityCard({required this.rank, required this.item});

  final int rank;
  final PriorityCase item;

  @override
  Widget build(BuildContext context) {
    return Card(
      child: Padding(
        padding: const EdgeInsets.all(16),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.start,
          children: [
            Row(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                SizedBox(
                  width: 34,
                  child: Padding(
                    padding: const EdgeInsets.only(top: 2),
                    child: Text(
                      '#$rank',
                      style: const TextStyle(
                        fontSize: 13,
                        fontWeight: FontWeight.w600,
                        color: ConsoleColors.textMuted,
                      ),
                    ),
                  ),
                ),
                Expanded(
                  child: Wrap(
                    spacing: 8,
                    runSpacing: 6,
                    crossAxisAlignment: WrapCrossAlignment.center,
                    children: [
                      Text(
                        item.txnId,
                        style: const TextStyle(
                          fontSize: 14,
                          fontWeight: FontWeight.w600,
                        ),
                      ),
                      StatusChip(status: item.status),
                      _BandChip(band: item.band),
                    ],
                  ),
                ),
                const SizedBox(width: 12),
                Column(
                  crossAxisAlignment: CrossAxisAlignment.end,
                  children: [
                    Text(
                      '${item.score}',
                      style: const TextStyle(
                        fontSize: 20,
                        fontWeight: FontWeight.w700,
                        height: 1.1,
                      ),
                    ),
                    const Text(
                      'score',
                      style: TextStyle(
                        fontSize: 11,
                        color: ConsoleColors.textMuted,
                      ),
                    ),
                  ],
                ),
              ],
            ),
            const SizedBox(height: 10),
            Wrap(
              spacing: 16,
              runSpacing: 4,
              children: [
                if (item.amountPaise != null)
                  _Meta(label: 'Amount ${formatMoney(item.amountPaise!)}'),
                if (item.variancePaise != null)
                  _Meta(label: 'Variance ${formatMoney(item.variancePaise!)}'),
                if (item.confidence != null)
                  _Meta(label: 'Confidence ${item.confidence}'),
              ],
            ),
            if (item.reasons.isNotEmpty) ...[
              const SizedBox(height: 8),
              Text(
                item.reasons.join(' · '),
                style: const TextStyle(
                  fontSize: 12,
                  color: ConsoleColors.textMuted,
                  height: 1.4,
                ),
              ),
            ],
          ],
        ),
      ),
    );
  }
}

class _Meta extends StatelessWidget {
  const _Meta({required this.label});

  final String label;

  @override
  Widget build(BuildContext context) {
    return Text(
      label,
      style: const TextStyle(fontSize: 12, color: ConsoleColors.textMuted),
    );
  }
}

class _BandChip extends StatelessWidget {
  const _BandChip({required this.band});

  final String band;

  Color get _color => switch (band) {
    'P1' => ConsoleColors.danger,
    'P2' => ConsoleColors.warning,
    'P3' => ConsoleColors.info,
    _ => ConsoleColors.textMuted,
  };

  @override
  Widget build(BuildContext context) {
    final color = _color;
    return Container(
      padding: const EdgeInsets.symmetric(horizontal: 8, vertical: 4),
      decoration: BoxDecoration(
        color: color.withValues(alpha: 0.12),
        borderRadius: BorderRadius.circular(6),
        border: Border.all(color: color.withValues(alpha: 0.32)),
      ),
      child: Text(
        band,
        style: TextStyle(
          color: color,
          fontSize: 12,
          fontWeight: FontWeight.w700,
          height: 1.2,
        ),
      ),
    );
  }
}
