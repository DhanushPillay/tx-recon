/* AUTOMATICALLY GENERATED CODE DO NOT MODIFY */
/*   To generate run: "serverpod generate"    */

// ignore_for_file: implementation_imports
// ignore_for_file: library_private_types_in_public_api
// ignore_for_file: non_constant_identifier_names
// ignore_for_file: public_member_api_docs
// ignore_for_file: type_literal_in_constant_pattern
// ignore_for_file: use_super_parameters
// ignore_for_file: invalid_use_of_internal_member

// ignore_for_file: no_leading_underscores_for_library_prefixes
import 'package:serverpod_client/serverpod_client.dart' as _isc;
import 'package:tx_recon_console_client/src/protocol/protocol.dart'
    as _ijsvprel;
import '../recon/recon_status.dart' as _i3ypmbm2;

/// One open case in the deterministic review queue. Advisory ordering only;
/// it carries no write authority.
abstract class PriorityCase
    implements _isc.SerializableModel, _isc.ProtocolSerialization {
  PriorityCase._({
    required this.txnId,
    required this.status,
    required this.score,
    required this.band,
    this.confidence,
    this.variancePaise,
    this.amountPaise,
    this.merchantId,
    this.instrumentType,
    this.currency,
    required this.reasons,
  });

  factory PriorityCase({
    required String txnId,
    required _i3ypmbm2.ReconStatus status,
    required int score,
    required String band,
    String? confidence,
    int? variancePaise,
    int? amountPaise,
    String? merchantId,
    String? instrumentType,
    String? currency,
    required List<String> reasons,
  }) = _PriorityCaseImpl;

  factory PriorityCase.fromJson(Map<String, dynamic> jsonSerialization) {
    return PriorityCase(
      txnId: jsonSerialization['txnId'] as String,
      status: _i3ypmbm2.ReconStatus.fromJson(
        (jsonSerialization['status'] as String),
      ),
      score: jsonSerialization['score'] as int,
      band: jsonSerialization['band'] as String,
      confidence: jsonSerialization['confidence'] as String?,
      variancePaise: jsonSerialization['variancePaise'] as int?,
      amountPaise: jsonSerialization['amountPaise'] as int?,
      merchantId: jsonSerialization['merchantId'] as String?,
      instrumentType: jsonSerialization['instrumentType'] as String?,
      currency: jsonSerialization['currency'] as String?,
      reasons: _ijsvprel.Protocol().deserialize<List<String>>(
        jsonSerialization['reasons'],
      ),
    );
  }

  String txnId;

  _i3ypmbm2.ReconStatus status;

  int score;

  /// P1 (highest) through P4.
  String band;

  /// Heuristic confidence from the console row fields: high, medium or low.
  String? confidence;

  int? variancePaise;

  int? amountPaise;

  String? merchantId;

  String? instrumentType;

  String? currency;

  List<String> reasons;

  /// Returns a shallow copy of this [PriorityCase]
  /// with some or all fields replaced by the given arguments.
  @_isc.useResult
  PriorityCase copyWith({
    String? txnId,
    _i3ypmbm2.ReconStatus? status,
    int? score,
    String? band,
    String? confidence,
    int? variancePaise,
    int? amountPaise,
    String? merchantId,
    String? instrumentType,
    String? currency,
    List<String>? reasons,
  });
  @override
  Map<String, dynamic> toJson() {
    return {
      '__className__': 'PriorityCase',
      'txnId': txnId,
      'status': status.toJson(),
      'score': score,
      'band': band,
      if (confidence != null) 'confidence': confidence,
      if (variancePaise != null) 'variancePaise': variancePaise,
      if (amountPaise != null) 'amountPaise': amountPaise,
      if (merchantId != null) 'merchantId': merchantId,
      if (instrumentType != null) 'instrumentType': instrumentType,
      if (currency != null) 'currency': currency,
      'reasons': reasons.toJson(),
    };
  }

  @override
  Map<String, dynamic> toJsonForProtocol() {
    return {
      '__className__': 'PriorityCase',
      'txnId': txnId,
      'status': status.toJson(),
      'score': score,
      'band': band,
      if (confidence != null) 'confidence': confidence,
      if (variancePaise != null) 'variancePaise': variancePaise,
      if (amountPaise != null) 'amountPaise': amountPaise,
      if (merchantId != null) 'merchantId': merchantId,
      if (instrumentType != null) 'instrumentType': instrumentType,
      if (currency != null) 'currency': currency,
      'reasons': reasons.toJson(),
    };
  }

  @override
  String toString() {
    return _isc.SerializationManager.encode(this);
  }
}

class _Undefined {}

class _PriorityCaseImpl extends PriorityCase {
  _PriorityCaseImpl({
    required String txnId,
    required _i3ypmbm2.ReconStatus status,
    required int score,
    required String band,
    String? confidence,
    int? variancePaise,
    int? amountPaise,
    String? merchantId,
    String? instrumentType,
    String? currency,
    required List<String> reasons,
  }) : super._(
         txnId: txnId,
         status: status,
         score: score,
         band: band,
         confidence: confidence,
         variancePaise: variancePaise,
         amountPaise: amountPaise,
         merchantId: merchantId,
         instrumentType: instrumentType,
         currency: currency,
         reasons: reasons,
       );

  /// Returns a shallow copy of this [PriorityCase]
  /// with some or all fields replaced by the given arguments.
  @_isc.useResult
  @override
  PriorityCase copyWith({
    String? txnId,
    _i3ypmbm2.ReconStatus? status,
    int? score,
    String? band,
    Object? confidence = _Undefined,
    Object? variancePaise = _Undefined,
    Object? amountPaise = _Undefined,
    Object? merchantId = _Undefined,
    Object? instrumentType = _Undefined,
    Object? currency = _Undefined,
    List<String>? reasons,
  }) {
    return PriorityCase(
      txnId: txnId ?? this.txnId,
      status: status ?? this.status,
      score: score ?? this.score,
      band: band ?? this.band,
      confidence: confidence is String? ? confidence : this.confidence,
      variancePaise: variancePaise is int? ? variancePaise : this.variancePaise,
      amountPaise: amountPaise is int? ? amountPaise : this.amountPaise,
      merchantId: merchantId is String? ? merchantId : this.merchantId,
      instrumentType: instrumentType is String?
          ? instrumentType
          : this.instrumentType,
      currency: currency is String? ? currency : this.currency,
      reasons: reasons ?? this.reasons.map((e0) => e0).toList(),
    );
  }
}
