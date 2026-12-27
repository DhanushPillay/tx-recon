// ignore: deprecated_member_use
import 'package:flutter/material.dart';
import 'package:tx_recon_console_client/tx_recon_console_client.dart';

import '../format.dart';
import '../theme.dart';
import 'status_chip.dart';

const _moneyStyle = TextStyle(
  fontSize: 13,
  fontWeight: FontWeight.w600,
  fontFeatures: [FontFeature.tabularFigures()],
);

const _mutedMoneyStyle = TextStyle(
  fontSize: 13,
  color: ConsoleColors.textMuted,
  fontFeatures: [FontFeature.tabularFigures()],
);

/// Queue of reconciled transactions. Rows are tappable when [onTap] is set.
/// Below 760px wide the table becomes stacked cards: no sideways scrolling.
class TransactionTable extends StatelessWidget {
  const TransactionTable({
    super.key,
    required this.transactions,
    this.onTap,
    this.emptyTitle = 'No transactions',
    this.emptyHint = 'Reconciliation results will appear here.',
  });

  final List<ReconTransaction> transactions;
  final void Function(ReconTransaction)? onTap;
  final String emptyTitle;
  final String emptyHint;

  @override
  Widget build(BuildContext context) {
    if (transactions.isEmpty) {
      return _EmptyQueue(title: emptyTitle, hint: emptyHint);
    }
    return LayoutBuilder(
      builder: (context, constraints) {
        if (constraints.maxWidth < 760) return _cardList();
        return _table();
      },
    );
  }

  Widget _table() {
    return Container(
      decoration: BoxDecoration(
        color: ConsoleColors.surface,
        borderRadius: BorderRadius.circular(12),
        border: Border.all(color: ConsoleColors.border),
      ),
      clipBehavior: Clip.antiAlias,
      child: Column(
        children: [
          Container(
            color: ConsoleColors.surfaceRaised,
            padding: const EdgeInsets.symmetric(horizontal: 16, vertical: 10),
            child: const Row(
              children: [
                Expanded(flex: 32, child: _Header('Status')),
                Expanded(flex: 26, child: _Header('Transaction')),
                Expanded(flex: 20, child: _Header('Merchant')),
                Expanded(flex: 16, child: _Header('Instrument')),
                Expanded(flex: 18, child: _Header('Amount', right: true)),
                Expanded(flex: 18, child: _Header('Settled', right: true)),
              ],
            ),
          ),
          for (var i = 0; i < transactions.length; i++) ...[
            if (i > 0) const Divider(height: 1, color: ConsoleColors.border),
            _tableRow(transactions[i]),
          ],
        ],
      ),
    );
  }

  Widget _tableRow(ReconTransaction t) {
    final settled = t.settledPaise;
    final row = Padding(
      padding: const EdgeInsets.symmetric(horizontal: 16, vertical: 10),
      child: Row(
        children: [
          Expanded(
            flex: 32,
            child: Align(
              alignment: Alignment.centerLeft,
              child: StatusChip(status: t.status),
            ),
          ),
          Expanded(
            flex: 26,
            child: Text(
              t.txnId,
              overflow: TextOverflow.ellipsis,
              style: const TextStyle(fontSize: 13, fontWeight: FontWeight.w600),
            ),
          ),
          Expanded(
            flex: 20,
            child: Text(
              t.merchantId,
              overflow: TextOverflow.ellipsis,
              style: const TextStyle(fontSize: 13),
            ),
          ),
          Expanded(
            flex: 16,
            child: Text(
              t.instrumentType,
              overflow: TextOverflow.ellipsis,
              style: const TextStyle(
                fontSize: 13,
                color: ConsoleColors.textMuted,
              ),
            ),
          ),
          Expanded(
            flex: 18,
            child: Text(
              formatMoney(t.amountPaise),
              textAlign: TextAlign.right,
              overflow: TextOverflow.ellipsis,
              style: _moneyStyle,
            ),
          ),
          Expanded(
            flex: 18,
            child: Text(
              settled == null ? '—' : formatMoney(settled),
              textAlign: TextAlign.right,
              overflow: TextOverflow.ellipsis,
              style: settled == null ? _mutedMoneyStyle : _moneyStyle,
            ),
          ),
        ],
      ),
    );
    if (onTap == null) return row;
    return Material(
      color: Colors.transparent,
      child: InkWell(
        onTap: () => onTap!(t),
        hoverColor: ConsoleColors.surfaceRaised,
        focusColor: ConsoleColors.surfaceRaised,
        child: row,
      ),
    );
  }

  Widget _cardList() {
    return Column(
      children: [
        for (var i = 0; i < transactions.length; i++) ...[
          if (i > 0) const SizedBox(height: 8),
          _card(transactions[i]),
        ],
      ],
    );
  }

  Widget _card(ReconTransaction t) {
    final settled = t.settledPaise;
    final content = Container(
      padding: const EdgeInsets.all(14),
      decoration: BoxDecoration(
        color: ConsoleColors.surface,
        borderRadius: BorderRadius.circular(10),
        border: Border.all(color: ConsoleColors.border),
      ),
      child: Column(
        crossAxisAlignment: CrossAxisAlignment.start,
        children: [
          Row(
            children: [
              Expanded(
                child: Align(
                  alignment: Alignment.centerLeft,
                  child: StatusChip(status: t.status),
                ),
              ),
              const SizedBox(width: 8),
              Text(formatMoney(t.amountPaise), style: _moneyStyle),
            ],
          ),
          const SizedBox(height: 8),
          Text(
            t.txnId,
            style: const TextStyle(fontSize: 13, fontWeight: FontWeight.w600),
          ),
          const SizedBox(height: 4),
          Text(
            '${t.merchantId} · ${t.instrumentType}'
            '${settled == null ? '' : ' · settled ${formatMoney(settled)}'}',
            style: const TextStyle(
              fontSize: 12,
              color: ConsoleColors.textMuted,
            ),
          ),
        ],
      ),
    );
    if (onTap == null) return content;
    return Material(
      color: Colors.transparent,
      child: InkWell(
        borderRadius: BorderRadius.circular(10),
        onTap: () => onTap!(t),
        child: content,
      ),
    );
  }
}

class _Header extends StatelessWidget {
  const _Header(this.text, {this.right = false});

  final String text;
  final bool right;

  @override
  Widget build(BuildContext context) {
    return Text(
      text,
      textAlign: right ? TextAlign.right : TextAlign.left,
      overflow: TextOverflow.ellipsis,
      style: const TextStyle(
        fontSize: 12,
        fontWeight: FontWeight.w600,
        color: ConsoleColors.textMuted,
      ),
    );
  }
}

class _EmptyQueue extends StatelessWidget {
  const _EmptyQueue({required this.title, required this.hint});

  final String title;
  final String hint;

  @override
  Widget build(BuildContext context) {
    return Container(
      width: double.infinity,
      padding: const EdgeInsets.all(28),
      decoration: BoxDecoration(
        color: ConsoleColors.surface,
        borderRadius: BorderRadius.circular(12),
        border: Border.all(color: ConsoleColors.border),
      ),
      child: Column(
        children: [
          const Icon(
            Icons.inbox_outlined,
            color: ConsoleColors.textMuted,
            size: 28,
          ),
          const SizedBox(height: 10),
          Text(
            title,
            style: const TextStyle(fontSize: 15, fontWeight: FontWeight.w600),
          ),
          const SizedBox(height: 4),
          Text(
            hint,
            textAlign: TextAlign.center,
            style: const TextStyle(
              fontSize: 13,
              color: ConsoleColors.textMuted,
            ),
          ),
        ],
      ),
    );
  }
}
