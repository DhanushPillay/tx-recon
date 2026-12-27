// ignore: deprecated_member_use
import 'package:flutter/material.dart';
import 'package:tx_recon_console_client/tx_recon_console_client.dart';

import '../format.dart';
import '../theme.dart';

/// Headline numbers from the reconciliation mart. The match rate leads; the
/// three supporting counts sit beside it on wide layouts and below on narrow.
class KpiRow extends StatelessWidget {
  const KpiRow({super.key, required this.summary});

  final DashboardSummary summary;

  @override
  Widget build(BuildContext context) {
    final tiles = [
      _StatTile(
        label: 'Matched',
        value: formatCount(summary.matched),
        caption: 'settled within tolerance',
      ),
      _StatTile(
        label: 'Exceptions',
        value: formatCount(summary.exceptions),
        caption: 'need a decision',
        tone: summary.exceptions > 0 ? ConsoleColors.danger : null,
      ),
      _StatTile(
        label: 'Residual',
        value: formatMoney(summary.residualPaise),
        caption: '|amount − settled| on exceptions',
      ),
    ];
    return LayoutBuilder(
      builder: (context, constraints) {
        final rate = _MatchRateCard(summary: summary);
        if (constraints.maxWidth >= 840) {
          return IntrinsicHeight(
            child: Row(
              crossAxisAlignment: CrossAxisAlignment.stretch,
              children: [
                Expanded(flex: 5, child: rate),
                const SizedBox(width: 12),
                for (var i = 0; i < tiles.length; i++) ...[
                  if (i > 0) const SizedBox(width: 12),
                  Expanded(flex: 3, child: tiles[i]),
                ],
              ],
            ),
          );
        }
        final tileWidth = (constraints.maxWidth - 12) / 2;
        return Column(
          crossAxisAlignment: CrossAxisAlignment.stretch,
          children: [
            rate,
            const SizedBox(height: 12),
            Wrap(
              spacing: 12,
              runSpacing: 12,
              children: [
                for (final tile in tiles)
                  SizedBox(width: tileWidth, child: tile),
              ],
            ),
          ],
        );
      },
    );
  }
}

class _MatchRateCard extends StatelessWidget {
  const _MatchRateCard({required this.summary});

  final DashboardSummary summary;

  @override
  Widget build(BuildContext context) {
    final resolved = summary.matched + summary.exceptions;
    final pct = summary.matchRate.isNaN
        ? '—'
        : '${(summary.matchRate * 100).clamp(0.0, 100.0).toStringAsFixed(1)}%';
    final fraction = summary.matchRate.isNaN
        ? 0.0
        : summary.matchRate.clamp(0.0, 1.0).toDouble();
    return Card(
      child: Padding(
        padding: const EdgeInsets.all(20),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.start,
          children: [
            const _StatLabel('Match rate'),
            const SizedBox(height: 10),
            Text(
              pct,
              style: const TextStyle(
                fontSize: 40,
                fontWeight: FontWeight.w700,
                height: 1.0,
                color: ConsoleColors.text,
                fontFeatures: [FontFeature.tabularFigures()],
              ),
            ),
            const SizedBox(height: 14),
            ClipRRect(
              borderRadius: BorderRadius.circular(4),
              child: LinearProgressIndicator(
                value: fraction,
                minHeight: 6,
                backgroundColor: ConsoleColors.border,
                valueColor: const AlwaysStoppedAnimation(ConsoleColors.accent),
              ),
            ),
            const SizedBox(height: 10),
            Text(
              '${formatCount(summary.matched)} matched of '
              '${formatCount(resolved)} resolved · pending excluded',
              style: const TextStyle(
                fontSize: 12,
                color: ConsoleColors.textMuted,
              ),
            ),
          ],
        ),
      ),
    );
  }
}

class _StatTile extends StatelessWidget {
  const _StatTile({
    required this.label,
    required this.value,
    required this.caption,
    this.tone,
  });

  final String label;
  final String value;
  final String caption;
  final Color? tone;

  @override
  Widget build(BuildContext context) {
    return Card(
      child: Padding(
        padding: const EdgeInsets.all(20),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.start,
          children: [
            _StatLabel(label),
            const SizedBox(height: 10),
            FittedBox(
              fit: BoxFit.scaleDown,
              alignment: Alignment.centerLeft,
              child: Text(
                value,
                style: TextStyle(
                  fontSize: 30,
                  fontWeight: FontWeight.w700,
                  height: 1.05,
                  color: tone ?? ConsoleColors.text,
                  fontFeatures: const [FontFeature.tabularFigures()],
                ),
              ),
            ),
            const SizedBox(height: 8),
            Text(
              caption,
              style: const TextStyle(
                fontSize: 12,
                color: ConsoleColors.textMuted,
              ),
            ),
          ],
        ),
      ),
    );
  }
}

class _StatLabel extends StatelessWidget {
  const _StatLabel(this.text);

  final String text;

  @override
  Widget build(BuildContext context) {
    return Text(
      text,
      style: Theme.of(context).textTheme.labelMedium?.copyWith(
        fontSize: 13,
        fontWeight: FontWeight.w600,
        color: ConsoleColors.textMuted,
      ),
    );
  }
}
