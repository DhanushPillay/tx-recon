// ignore: deprecated_member_use
import 'package:flutter/material.dart';

import '../theme.dart';
import '../widgets/page_header.dart';

/// Benchmark results from docs/BENCHMARKS.md, drawn as proportional bars.
///
/// Static numbers only (no client call): the console seed is synthetic, so
/// these measured pipeline figures live here as documentation, not live data.
class BenchmarksScreen extends StatelessWidget {
  const BenchmarksScreen({super.key});

  @override
  Widget build(BuildContext context) {
    return SingleChildScrollView(
      padding: consolePagePadding(context),
      child: Center(
        child: ConstrainedBox(
          constraints: const BoxConstraints(maxWidth: 1000),
          child: Column(
            crossAxisAlignment: CrossAxisAlignment.stretch,
            children: [
              const PageHeader(
                title: 'Benchmarks',
                subtitle:
                    'Measured numbers from the lakehouse pipeline — and the '
                    'honest limits of what they prove.',
              ),
              const SizedBox(height: 12),
              _SectionCard(
                icon: Icons.science_outlined,
                title: 'What these numbers can and cannot prove',
                children: [
                  const _Bullet(
                    'There is no independently measured reconciliation accuracy '
                    'for this system, and there cannot be one yet: no public '
                    'dataset pairs real gateway webhooks with matching bank '
                    'settlement files.',
                  ),
                  const _Bullet(
                    'The only correctness number is 41 hand-labelled cases in '
                    'tests/fixtures/recon_cases.yaml — pass/fail checks where '
                    'every expected value was typed by hand, not produced by '
                    'the code under test.',
                  ),
                  const _Bullet(
                    'The 94.63% sample figure is generator arithmetic (sha256 '
                    'buckets over injected fault mixes), used as a mix sanity '
                    'check with an 85% gate — not an accuracy claim.',
                  ),
                ],
              ),
              const SizedBox(height: 12),
              _SectionCard(
                icon: Icons.percent_outlined,
                title: 'Which match rate? It depends on the denominator',
                children: [
                  _BarRow(
                    label: 'Pipeline end-to-end',
                    fraction: 87.97 / 94.71,
                    value: '87.97%',
                    color: ConsoleColors.accent,
                  ),
                  _BarRow(
                    label: 'Pipeline joined',
                    fraction: 92.60 / 94.71,
                    value: '92.60%',
                    color: ConsoleColors.accent,
                  ),
                  _BarRow(
                    label: 'Loader-plan end-to-end',
                    fraction: 89.98 / 94.71,
                    value: '89.98%',
                    color: ConsoleColors.info,
                  ),
                  _BarRow(
                    label: 'Loader-plan joined',
                    fraction: 1,
                    value: '94.71%',
                    color: ConsoleColors.info,
                  ),
                  const _Bullet(
                    'End-to-end counts late orphans in the denominator '
                    '(11,115,704 matched of 12,635,227 rows); joined counts '
                    'only rows with a settlement leg (11,115,704 of '
                    '11,115,704 + 887,543). Same pipeline, two honest answers.',
                  ),
                  const _Bullet(
                    'The loader-plan harness sits ~253k rows higher because '
                    'its latest-wins dedup drops duplicate settlements that '
                    'the pipeline fold-sums into one row.',
                  ),
                ],
              ),
              const SizedBox(height: 12),
              _SectionCard(
                icon: Icons.donut_large_outlined,
                title: '12.6M pipeline outcome',
                children: [
                  _BarRow(
                    label: 'Matched',
                    fraction: 0.880,
                    value: '88.0%',
                    color: ConsoleColors.success,
                  ),
                  _BarRow(
                    label: 'Fee mismatch',
                    fraction: 0.07,
                    value: '7.0%',
                    color: ConsoleColors.warning,
                  ),
                  _BarRow(
                    label: 'Late orphan',
                    fraction: 0.05,
                    value: '5.0%',
                    color: ConsoleColors.danger,
                  ),
                  const _Bullet(
                    'Counts: 11,115,704 matched, 887,543 fee mismatch, '
                    '631,980 late orphans — these three sum to the 12,635,227 '
                    'row total.',
                  ),
                ],
              ),
              const SizedBox(height: 12),
              _SectionCard(
                icon: Icons.speed_outlined,
                title: 'Validation speed on a 12.9M-row file',
                children: [
                  _BarRow(
                    label: 'Polars',
                    fraction: 1,
                    value: '7.07M rows/s',
                    color: ConsoleColors.accent,
                  ),
                  _BarRow(
                    label: 'Manual pandas',
                    fraction: 2.93 / 7.07,
                    value: '2.93M rows/s',
                    color: ConsoleColors.info,
                  ),
                  _BarRow(
                    label: 'Pandera',
                    fraction: 1.24 / 7.07,
                    value: '1.24M rows/s',
                    color: ConsoleColors.info,
                  ),
                  _BarRow(
                    label: 'Pydantic row-loop',
                    fraction: 0.132 / 7.07,
                    value: '132K rows/s',
                    color: ConsoleColors.textMuted,
                  ),
                  const _Bullet(
                    'Polars is ~54x faster than the row loop. Pandera stays '
                    'in the pipeline despite the slower number: it carries '
                    'the schema contract and quarantine split, not just speed.',
                  ),
                ],
              ),
              const SizedBox(height: 12),
              _SectionCard(
                icon: Icons.send_outlined,
                title: 'Kafka producer (Redpanda)',
                children: [
                  const Wrap(
                    spacing: 8,
                    runSpacing: 8,
                    children: [
                      _StackChip(label: '224,237 msgs/s'),
                      _StackChip(label: 'acks=all'),
                      _StackChip(label: 'lz4 compression'),
                      _StackChip(label: '1M real rows'),
                    ],
                  ),
                  const SizedBox(height: 16),
                  _BarRow(
                    label: 'p50 latency',
                    fraction: 0.75 / 2.82,
                    value: '0.75ms',
                    color: ConsoleColors.info,
                  ),
                  _BarRow(
                    label: 'p95 latency',
                    fraction: 1.17 / 2.82,
                    value: '1.17ms',
                    color: ConsoleColors.info,
                  ),
                  _BarRow(
                    label: 'p99 latency',
                    fraction: 1,
                    value: '2.82ms',
                    color: ConsoleColors.info,
                  ),
                  const _Bullet(
                    'Serial-ack producer latency against local Redpanda: the '
                    'tail (p99) stays under 3ms at full throughput.',
                  ),
                ],
              ),
              const SizedBox(height: 12),
              _SectionCard(
                icon: Icons.table_chart_outlined,
                title: 'Iceberg MERGE time at 50% updates',
                children: [
                  _BarRow(
                    label: '1M rows',
                    fraction: 11.21 / 34.32,
                    value: '11.21s',
                    color: ConsoleColors.accent,
                  ),
                  _BarRow(
                    label: '5M rows',
                    fraction: 19.81 / 34.32,
                    value: '19.81s',
                    color: ConsoleColors.accent,
                  ),
                  _BarRow(
                    label: '12M rows',
                    fraction: 1,
                    value: '34.32s',
                    color: ConsoleColors.accent,
                  ),
                  const _Bullet(
                    'Throughput rises with size (44,623 -> 126,199 -> 174,825 '
                    'rows/s) as fixed scan costs amortize; match rate stays '
                    '~94.7% across sizes, above the 85% gate.',
                  ),
                  const _Bullet(
                    'At 10% updates the same MERGE takes 3.09s / 12.0s / '
                    '18.69s — update share, not table size, drives the cost.',
                  ),
                ],
              ),
              const SizedBox(height: 12),
              _SectionCard(
                icon: Icons.show_chart_outlined,
                title: 'Streaming and the regression gate',
                children: [
                  const Wrap(
                    spacing: 8,
                    runSpacing: 8,
                    children: [
                      _StackChip(label: '12,832 rows/s sustained 120s'),
                    ],
                  ),
                  const SizedBox(height: 16),
                  const _Bullet(
                    'Structured streaming ingested 1,540,000 rows at 12,832 '
                    'rows/s over 16 partitions.',
                  ),
                  const _Bullet(
                    'The regression gate fails a build if throughput drops '
                    'more than 15%, p95/p99 latency rises more than 20%, '
                    'Iceberg rows/s drops more than 15%, or the sample mix '
                    'falls below 85%.',
                  ),
                  const _Bullet(
                    'A hardware fingerprint warns when benchmarks run on a '
                    'different machine than the baseline, so speed deltas '
                    'are not mistaken for regressions.',
                  ),
                ],
              ),
              const SizedBox(height: 12),
              const _SectionCard(
                icon: Icons.info_outline,
                title: 'How to read these numbers',
                body:
                    'Measured 9 Oct 2026 on a single-node Windows machine '
                    '(28 cores, 15.8 GB RAM, Python 3.11.14, Spark 3.5.1, '
                    'JDK 17, Iceberg 1.11.0, Nessie 0.107.9). Full tables '
                    'live in docs/BENCHMARKS.md in the repo. Treat every '
                    'figure as a floor for this hardware, not a cloud-scale '
                    'claim.',
              ),
            ],
          ),
        ),
      ),
    );
  }
}

/// Card with an icon+title heading and either a paragraph or child widgets.
class _SectionCard extends StatelessWidget {
  const _SectionCard({
    required this.icon,
    required this.title,
    this.body,
    this.children,
  });

  final IconData icon;
  final String title;
  final String? body;
  final List<Widget>? children;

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
                Icon(icon, size: 19, color: ConsoleColors.accent),
                const SizedBox(width: 10),
                Expanded(
                  child: Text(
                    title,
                    style: const TextStyle(
                      fontSize: 16,
                      fontWeight: FontWeight.w600,
                    ),
                  ),
                ),
              ],
            ),
            const SizedBox(height: 12),
            if (body != null)
              Text(
                body!,
                style: const TextStyle(
                  fontSize: 14,
                  color: ConsoleColors.textMuted,
                  height: 1.55,
                ),
              ),
            ...?children,
          ],
        ),
      ),
    );
  }
}

/// One labelled proportional bar: name left, track middle, value right.
class _BarRow extends StatelessWidget {
  const _BarRow({
    required this.label,
    required this.fraction,
    required this.value,
    this.color,
  });

  final String label;

  /// 0..1 share of the longest bar in the group.
  final double fraction;
  final String value;
  final Color? color;

  @override
  Widget build(BuildContext context) {
    final fill = color ?? ConsoleColors.accent;
    final widthFactor = fraction.clamp(0.01, 1.0).toDouble();
    return Padding(
      padding: const EdgeInsets.only(bottom: 10),
      child: Row(
        children: [
          SizedBox(
            width: 150,
            child: Text(
              label,
              style: const TextStyle(fontSize: 13),
            ),
          ),
          Expanded(
            child: Container(
              height: 14,
              decoration: BoxDecoration(
                color: ConsoleColors.surfaceRaised,
                borderRadius: BorderRadius.circular(7),
                border: Border.all(color: ConsoleColors.border),
              ),
              child: FractionallySizedBox(
                widthFactor: widthFactor,
                alignment: Alignment.centerLeft,
                child: Container(
                  height: 14,
                  decoration: BoxDecoration(
                    color: fill,
                    borderRadius: BorderRadius.circular(7),
                  ),
                ),
              ),
            ),
          ),
          const SizedBox(width: 12),
          SizedBox(
            width: 92,
            child: Text(
              value,
              textAlign: TextAlign.right,
              style: const TextStyle(
                fontSize: 13,
                fontWeight: FontWeight.w600,
              ),
            ),
          ),
        ],
      ),
    );
  }
}

/// Bullet row: small accent dot plus wrapped text.
class _Bullet extends StatelessWidget {
  const _Bullet(this.text);

  final String text;

  @override
  Widget build(BuildContext context) {
    return Padding(
      padding: const EdgeInsets.only(bottom: 8),
      child: Row(
        crossAxisAlignment: CrossAxisAlignment.start,
        children: [
          const Padding(
            padding: EdgeInsets.only(top: 7),
            child: Icon(Icons.circle, size: 6, color: ConsoleColors.accent),
          ),
          const SizedBox(width: 10),
          Expanded(
            child: Text(
              text,
              style: const TextStyle(
                fontSize: 14,
                color: ConsoleColors.textMuted,
                height: 1.55,
              ),
            ),
          ),
        ],
      ),
    );
  }
}

/// Small pill naming one measured figure.
class _StackChip extends StatelessWidget {
  const _StackChip({required this.label});

  final String label;

  @override
  Widget build(BuildContext context) {
    return Container(
      padding: const EdgeInsets.symmetric(horizontal: 10, vertical: 6),
      decoration: BoxDecoration(
        color: ConsoleColors.surfaceRaised,
        borderRadius: BorderRadius.circular(999),
        border: Border.all(color: ConsoleColors.border),
      ),
      child: Text(
        label,
        style: const TextStyle(fontSize: 12, fontWeight: FontWeight.w500),
      ),
    );
  }
}
