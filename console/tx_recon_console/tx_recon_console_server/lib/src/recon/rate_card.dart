import 'dart:convert';

/// One resolved fee rate: MDR and GST in basis points plus the tolerance
/// (in paise) allowed when matching a settlement amount.
class InstrumentRate {
  const InstrumentRate({
    required this.mdrBps,
    required this.gstBps,
    required this.tolerancePaise,
  });

  factory InstrumentRate.fromJson(Map<String, dynamic> json) => InstrumentRate(
    mdrBps: json['mdrBps'] as int,
    gstBps: json['gstBps'] as int,
    tolerancePaise: json['tolerancePaise'] as int,
  );

  final int mdrBps;
  final int gstBps;
  final int tolerancePaise;
}

/// Rate card resolved from config/fee_rates.yaml by
/// scripts/export_console_seed.py.
class RateCard {
  RateCard._({
    required this.version,
    required this.defaultRate,
    required this.instruments,
    required this.merchantRates,
  });

  factory RateCard.fromJson(Map<String, dynamic> json) {
    Map<String, InstrumentRate> rates(String key) =>
        (json[key] as Map<String, dynamic>).map(
          (name, value) => MapEntry(
            name,
            InstrumentRate.fromJson(value as Map<String, dynamic>),
          ),
        );
    return RateCard._(
      version: json['version'] as String,
      defaultRate: InstrumentRate(
        mdrBps: json['defaultMdrBps'] as int? ?? 150,
        gstBps: json['defaultGstBps'] as int? ?? 1800,
        tolerancePaise: json['defaultTolerancePaise'] as int? ?? 1,
      ),
      instruments: rates('instruments'),
      merchantRates: rates('merchants'),
    );
  }

  factory RateCard.fromJsonString(String source) =>
      RateCard.fromJson(jsonDecode(source) as Map<String, dynamic>);

  final String version;

  /// Card-level rate, used when neither a merchant override nor an
  /// instrument-specific rate exists.
  final InstrumentRate defaultRate;

  final Map<String, InstrumentRate> instruments;

  /// Keyed by `<merchantId>/<INSTRUMENT>`.
  final Map<String, InstrumentRate> merchantRates;

  /// Merchant override, then instrument rate, then the card default -
  /// the same precedence the pipeline's FeeEngine uses.
  InstrumentRate rateFor(String instrumentType, {String? merchantId}) {
    if (merchantId != null) {
      final override = merchantRates['$merchantId/$instrumentType'];
      if (override != null) return override;
    }
    return instruments[instrumentType] ?? defaultRate;
  }
}
