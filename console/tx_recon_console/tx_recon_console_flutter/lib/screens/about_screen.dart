// ignore: deprecated_member_use
import 'package:flutter/material.dart';

import '../theme.dart';
import '../widgets/page_header.dart';

/// Static explainer for judges and first-time visitors: what tx-recon is,
/// how the three-leg match works, what this console shows, and where the
/// numbers come from. No server call — everything here is fixed text that
/// mirrors docs/PROJECT_EXPLAINED.md and docs/AI_AGENT.md.
class AboutScreen extends StatelessWidget {
  const AboutScreen({super.key});

  @override
  Widget build(BuildContext context) {
    return SingleChildScrollView(
      padding: consolePagePadding(context),
      child: Center(
        child: ConstrainedBox(
          constraints: const BoxConstraints(maxWidth: 1000),
          child: Column(
            crossAxisAlignment: CrossAxisAlignment.start,
            children: [
              const PageHeader(
                title: 'About tx-recon',
                subtitle:
                    'A lakehouse that reconciles payment-gateway records '
                    'against bank settlement files — and this console, which '
                    'shows its output on synthetic demo data.',
              ),
              const SizedBox(height: 20),
              const _SectionCard(
                icon: Icons.compare_arrows,
                title: 'The problem',
                body:
                    'Every online payment creates two records: the payment '
                    'app’s instant notification, and the bank’s next-day '
                    'settlement statement. Someone has to check that they '
                    'agree — including the fee (MDR) plus GST the gateway '
                    'charged. Done by hand in spreadsheets, that check is '
                    'slow at month-end and quietly hides lost money when a '
                    'gateway takes a slightly bigger fee than it should.',
              ),
              const SizedBox(height: 12),
              const _SectionCard(
                icon: Icons.account_balance,
                title: 'How a payment gets reconciled',
                children: [
                  _Flow(),
                  SizedBox(height: 14),
                  _Bullet(
                    'Listen. Payment notifications arrive in real time and '
                    'are collected into a bucket-partitioned Iceberg table, '
                    'so matches scan only the relevant file groups.',
                  ),
                  _Bullet(
                    'Receive. The next day the gateway’s settlement file '
                    'arrives as a CSV, tagged to its provider batch — not '
                    'just a calendar date — so cut-offs and holidays don’t '
                    'create false “missing” cases.',
                  ),
                  _Bullet(
                    'Check the file. Before anything is trusted, the file is '
                    'scanned for card numbers, fingerprinted so the same '
                    'file dropped twice is recognised, and column-checked. '
                    'Bad rows are quarantined for a human, never dropped '
                    'silently.',
                  ),
                  _Bullet(
                    'Publish safely. The day’s data lands on an isolated '
                    'branch first; only when the checks pass is it merged '
                    'into the main table (write-audit-publish). If checks '
                    'fail, the branch is dropped and the table is untouched.',
                  ),
                  _Bullet(
                    'Recompute every fee. A versioned rate card (fee per '
                    'payment method + 18% GST + per-merchant overrides) '
                    'recomputes what each fee should have been — in whole '
                    'paise only, never decimals, so rounding cannot corrupt '
                    'money math. Example: ₹1,000 becomes fee ₹20 + GST '
                    '₹3.60 = expected net ₹976.40.',
                  ),
                  _Bullet(
                    'Match three ways. Each payment is compared with the '
                    'settlement record, then an independent MT940 bank '
                    'statement check looks for the matching bank credit — '
                    'a gateway-consistent error is invisible without this '
                    'third leg. Tiny rounding differences (≤1 paise) pass; '
                    'everything else becomes a named exception for a human.',
                  ),
                  _Bullet(
                    'Repeat safely. Re-runs never double-count: the match '
                    'is an idempotent MERGE, late corrections update the '
                    'previous answer, and every manual fix is append-only '
                    'with maker-checker sign-off.',
                  ),
                ],
              ),
              const SizedBox(height: 12),
              const _SectionCard(
                icon: Icons.layers_outlined,
                title: 'The lakehouse stack',
                children: [
                  _Bullet(
                    'The Python/Spark pipeline runs on Kafka/Redpanda, '
                    'Spark, Apache Iceberg with Nessie catalogs, Trino and '
                    'MinIO — the same stack this console’s numbers were '
                    'produced on.',
                  ),
                  SizedBox(height: 10),
                  Wrap(
                    spacing: 8,
                    runSpacing: 8,
                    children: [
                      _StackChip(label: 'Kafka / Redpanda'),
                      _StackChip(label: 'Apache Spark'),
                      _StackChip(label: 'Iceberg + Nessie'),
                      _StackChip(label: 'Trino'),
                      _StackChip(label: 'MinIO (S3)'),
                      _StackChip(label: 'Integer-paise fee engine'),
                    ],
                  ),
                ],
              ),
              const SizedBox(height: 12),
              const _SectionCard(
                icon: Icons.smart_toy_outlined,
                title: 'The AI investigator agent',
                body:
                    'Alongside the pipeline sits a read-only agent '
                    '(src/agent) that explains any verdict: it reads a '
                    'pinned snapshot through allow-listed tools, cites the '
                    'exact rows it used, and every answer must pass a '
                    'verifier before it is shown. An optional LLM composer '
                    'can draft the explanation, but money math stays with '
                    'the deterministic fee engine and the agent can never '
                    'create or change a MATCHED verdict. The Review '
                    'priority tab in this console is its deterministic '
                    'queue ordering, mirrored in Dart.',
              ),
              const SizedBox(height: 12),
              const _SectionCard(
                icon: Icons.dashboard_outlined,
                title: 'What you are looking at here',
                children: [
                  _Bullet(
                    'Dashboard — match rate, exception mix and residual '
                    'paise over the seeded transactions.',
                  ),
                  _Bullet(
                    'Exceptions — filter the queue by status, open a '
                    'transaction to see its fee breakdown, and record a '
                    'maker-checker approval. Approving writes an audit '
                    'log; it never changes a status.',
                  ),
                  _Bullet(
                    'Demo matcher — paste a settlement CSV and watch the '
                    'same fee math re-run live in Dart (parity-checked '
                    'against the Python engine).',
                  ),
                  _Bullet(
                    'Review priority — the open cases ordered P1–P4 by '
                    'status, variance beyond tolerance, and confidence '
                    'points, with the reasons shown.',
                  ),
                  _Bullet(
                    'Benchmarks — the measured pipeline numbers drawn as '
                    'bars, with an honest note on what they cannot prove.',
                  ),
                  _Bullet(
                    'All data here is synthetic seed data generated for '
                    'demonstration — no production or third-party records.',
                  ),
                ],
              ),
              const SizedBox(height: 12),
              const _SectionCard(
                icon: Icons.query_stats_outlined,
                title: 'Numbers we can stand behind',
                children: [
                  _Bullet(
                    '12.6M-row end-to-end run on an ordinary desktop: about '
                    '5 minutes, 87.97% matched on a deliberately injected '
                    '~10% exception mix (health gate ≥85%).',
                  ),
                  _Bullet(
                    '10k real sample: 94.6% matched — a mix check (the '
                    'loader targets ~90%), not independently labelled '
                    'accuracy. Correctness is pinned separately by 41 '
                    'hand-labelled reconciliation cases.',
                  ),
                  _Bullet(
                    'Every published number in the repo docs was measured; '
                    'anything marked pending is genuinely not done yet.',
                  ),
                ],
              ),
              const SizedBox(height: 12),
              const _SectionCard(
                icon: Icons.info_outline,
                title: 'Honest limits',
                body:
                    'This is a single-node demonstration, not a production '
                    'system: fees are INR-only by ledger design, and the '
                    'cloud deployment pieces (Terraform, cross-region, '
                    'RBAC) are skeletons rather than finished '
                    'infrastructure. The full story — architecture, '
                    'benchmarks, runbook and the agent design — lives in '
                    'the repository.',
              ),
              const SizedBox(height: 12),
              const _SectionCard(
                icon: Icons.link,
                title: 'Source code',
                children: [
                  SelectableText(
                    'https://github.com/DhanushPillay/tx-recon',
                    style: TextStyle(
                      fontSize: 14,
                      color: ConsoleColors.accent,
                      height: 1.5,
                    ),
                  ),
                ],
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
                Text(
                  title,
                  style: const TextStyle(
                    fontSize: 16,
                    fontWeight: FontWeight.w600,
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

/// One numbered-looking step in the three-leg flow.
class _Flow extends StatelessWidget {
  const _Flow();

  @override
  Widget build(BuildContext context) {
    const steps = [
      ('Webhook', 'instant notification'),
      ('Settlement', 'gateway file, next day'),
      ('Bank statement', 'MT940 cross-check'),
    ];
    return Wrap(
      spacing: 8,
      runSpacing: 8,
      crossAxisAlignment: WrapCrossAlignment.center,
      children: [
        for (var i = 0; i < steps.length; i++) ...[
          Container(
            padding: const EdgeInsets.symmetric(horizontal: 12, vertical: 10),
            decoration: BoxDecoration(
              color: ConsoleColors.surfaceRaised,
              borderRadius: BorderRadius.circular(8),
              border: Border.all(color: ConsoleColors.border),
            ),
            child: Column(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                Text(
                  steps[i].$1,
                  style: const TextStyle(
                    fontSize: 13,
                    fontWeight: FontWeight.w600,
                  ),
                ),
                Text(
                  steps[i].$2,
                  style: const TextStyle(
                    fontSize: 11,
                    color: ConsoleColors.textMuted,
                  ),
                ),
              ],
            ),
          ),
          if (i != steps.length - 1)
            const Icon(
              Icons.arrow_forward,
              size: 16,
              color: ConsoleColors.textMuted,
            ),
        ],
        const Icon(
          Icons.arrow_forward,
          size: 16,
          color: ConsoleColors.textMuted,
        ),
        Container(
          padding: const EdgeInsets.symmetric(horizontal: 12, vertical: 10),
          decoration: BoxDecoration(
            color: ConsoleColors.accent.withValues(alpha: 0.12),
            borderRadius: BorderRadius.circular(8),
            border: Border.all(
              color: ConsoleColors.accent.withValues(alpha: 0.4),
            ),
          ),
          child: const Text(
            'Matched or named exception',
            style: TextStyle(fontSize: 13, fontWeight: FontWeight.w600),
          ),
        ),
      ],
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

/// Small pill naming one stack component.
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
