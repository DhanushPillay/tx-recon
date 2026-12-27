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
import '../recon/recon_status.dart' as _i3ypmbm2;

/// One reconciled transaction, mirroring the pipeline's
/// nessie.db.fact_reconciliation mart plus the fee breakdown.
abstract class ReconTransaction
    implements _isc.SerializableModel, _isc.ProtocolSerialization {
  ReconTransaction._({
    this.id,
    required this.txnId,
    required this.amountPaise,
    required this.feePaise,
    required this.gstPaise,
    required this.netPaise,
    this.settledPaise,
    required this.currency,
    required this.status,
    required this.merchantId,
    required this.instrumentType,
    this.bankRefId,
    this.transactedAt,
    required this.isDemo,
  });

  factory ReconTransaction({
    int? id,
    required String txnId,
    required int amountPaise,
    required int feePaise,
    required int gstPaise,
    required int netPaise,
    int? settledPaise,
    required String currency,
    required _i3ypmbm2.ReconStatus status,
    required String merchantId,
    required String instrumentType,
    String? bankRefId,
    DateTime? transactedAt,
    required bool isDemo,
  }) = _ReconTransactionImpl;

  factory ReconTransaction.fromJson(Map<String, dynamic> jsonSerialization) {
    return ReconTransaction(
      id: jsonSerialization['id'] as int?,
      txnId: jsonSerialization['txnId'] as String,
      amountPaise: jsonSerialization['amountPaise'] as int,
      feePaise: jsonSerialization['feePaise'] as int,
      gstPaise: jsonSerialization['gstPaise'] as int,
      netPaise: jsonSerialization['netPaise'] as int,
      settledPaise: jsonSerialization['settledPaise'] as int?,
      currency: jsonSerialization['currency'] as String,
      status: _i3ypmbm2.ReconStatus.fromJson(
        (jsonSerialization['status'] as String),
      ),
      merchantId: jsonSerialization['merchantId'] as String,
      instrumentType: jsonSerialization['instrumentType'] as String,
      bankRefId: jsonSerialization['bankRefId'] as String?,
      transactedAt: jsonSerialization['transactedAt'] == null
          ? null
          : _isc.DateTimeJsonExtension.fromJson(
              jsonSerialization['transactedAt'],
            ),
      isDemo: _isc.BoolJsonExtension.fromJson(jsonSerialization['isDemo']),
    );
  }

  /// The database id, set if the object has been inserted into the
  /// database or if it has been fetched from the database. Otherwise,
  /// the id will be null.
  int? id;

  /// Gateway transaction id (unique per row).
  String txnId;

  /// Gross amount charged to the customer, in paise.
  int amountPaise;

  /// Expected total fee (MDR + GST), in paise.
  int feePaise;

  /// Expected GST on the fee, in paise.
  int gstPaise;

  /// Expected net settlement (amount - fee - gst), in paise.
  int netPaise;

  /// Amount seen in the settlement file, in paise. Null when absent.
  int? settledPaise;

  String currency;

  _i3ypmbm2.ReconStatus status;

  String merchantId;

  String instrumentType;

  String? bankRefId;

  DateTime? transactedAt;

  /// True for rows produced by the console's demo matcher.
  bool isDemo;

  /// Returns a shallow copy of this [ReconTransaction]
  /// with some or all fields replaced by the given arguments.
  @_isc.useResult
  ReconTransaction copyWith({
    int? id,
    String? txnId,
    int? amountPaise,
    int? feePaise,
    int? gstPaise,
    int? netPaise,
    int? settledPaise,
    String? currency,
    _i3ypmbm2.ReconStatus? status,
    String? merchantId,
    String? instrumentType,
    String? bankRefId,
    DateTime? transactedAt = const _isc.$UndefinedDateTime(),
    bool? isDemo,
  });
  @override
  Map<String, dynamic> toJson() {
    return {
      '__className__': 'ReconTransaction',
      if (id != null) 'id': id,
      'txnId': txnId,
      'amountPaise': amountPaise,
      'feePaise': feePaise,
      'gstPaise': gstPaise,
      'netPaise': netPaise,
      if (settledPaise != null) 'settledPaise': settledPaise,
      'currency': currency,
      'status': status.toJson(),
      'merchantId': merchantId,
      'instrumentType': instrumentType,
      if (bankRefId != null) 'bankRefId': bankRefId,
      if (transactedAt != null) 'transactedAt': transactedAt?.toJson(),
      'isDemo': isDemo,
    };
  }

  @override
  Map<String, dynamic> toJsonForProtocol() {
    return {
      '__className__': 'ReconTransaction',
      if (id != null) 'id': id,
      'txnId': txnId,
      'amountPaise': amountPaise,
      'feePaise': feePaise,
      'gstPaise': gstPaise,
      'netPaise': netPaise,
      if (settledPaise != null) 'settledPaise': settledPaise,
      'currency': currency,
      'status': status.toJson(),
      'merchantId': merchantId,
      'instrumentType': instrumentType,
      if (bankRefId != null) 'bankRefId': bankRefId,
      if (transactedAt != null) 'transactedAt': transactedAt?.toJson(),
      'isDemo': isDemo,
    };
  }

  @override
  String toString() {
    return _isc.SerializationManager.encode(this);
  }
}

class _Undefined {}

class _ReconTransactionImpl extends ReconTransaction {
  _ReconTransactionImpl({
    int? id,
    required String txnId,
    required int amountPaise,
    required int feePaise,
    required int gstPaise,
    required int netPaise,
    int? settledPaise,
    required String currency,
    required _i3ypmbm2.ReconStatus status,
    required String merchantId,
    required String instrumentType,
    String? bankRefId,
    DateTime? transactedAt,
    required bool isDemo,
  }) : super._(
         id: id,
         txnId: txnId,
         amountPaise: amountPaise,
         feePaise: feePaise,
         gstPaise: gstPaise,
         netPaise: netPaise,
         settledPaise: settledPaise,
         currency: currency,
         status: status,
         merchantId: merchantId,
         instrumentType: instrumentType,
         bankRefId: bankRefId,
         transactedAt: transactedAt,
         isDemo: isDemo,
       );

  /// Returns a shallow copy of this [ReconTransaction]
  /// with some or all fields replaced by the given arguments.
  @_isc.useResult
  @override
  ReconTransaction copyWith({
    Object? id = _Undefined,
    String? txnId,
    int? amountPaise,
    int? feePaise,
    int? gstPaise,
    int? netPaise,
    Object? settledPaise = _Undefined,
    String? currency,
    _i3ypmbm2.ReconStatus? status,
    String? merchantId,
    String? instrumentType,
    Object? bankRefId = _Undefined,
    DateTime? transactedAt = const _isc.$UndefinedDateTime(),
    bool? isDemo,
  }) {
    return ReconTransaction(
      id: id is int? ? id : this.id,
      txnId: txnId ?? this.txnId,
      amountPaise: amountPaise ?? this.amountPaise,
      feePaise: feePaise ?? this.feePaise,
      gstPaise: gstPaise ?? this.gstPaise,
      netPaise: netPaise ?? this.netPaise,
      settledPaise: settledPaise is int? ? settledPaise : this.settledPaise,
      currency: currency ?? this.currency,
      status: status ?? this.status,
      merchantId: merchantId ?? this.merchantId,
      instrumentType: instrumentType ?? this.instrumentType,
      bankRefId: bankRefId is String? ? bankRefId : this.bankRefId,
      transactedAt: transactedAt is _isc.UndefinedSentinel
          ? this.transactedAt
          : transactedAt,
      isDemo: isDemo ?? this.isDemo,
    );
  }
}
