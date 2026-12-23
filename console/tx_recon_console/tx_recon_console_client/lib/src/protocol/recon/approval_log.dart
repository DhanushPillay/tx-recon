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

/// Maker-checker record for an approved exception.
abstract class ApprovalLog
    implements _isc.SerializableModel, _isc.ProtocolSerialization {
  ApprovalLog._({
    this.id,
    required this.txnId,
    required this.reason,
    required this.approvedAt,
  });

  factory ApprovalLog({
    int? id,
    required String txnId,
    required String reason,
    required DateTime approvedAt,
  }) = _ApprovalLogImpl;

  factory ApprovalLog.fromJson(Map<String, dynamic> jsonSerialization) {
    return ApprovalLog(
      id: jsonSerialization['id'] as int?,
      txnId: jsonSerialization['txnId'] as String,
      reason: jsonSerialization['reason'] as String,
      approvedAt: _isc.DateTimeJsonExtension.fromJson(
        jsonSerialization['approvedAt'],
      ),
    );
  }

  /// The database id, set if the object has been inserted into the
  /// database or if it has been fetched from the database. Otherwise,
  /// the id will be null.
  int? id;

  String txnId;

  String reason;

  DateTime approvedAt;

  /// Returns a shallow copy of this [ApprovalLog]
  /// with some or all fields replaced by the given arguments.
  @_isc.useResult
  ApprovalLog copyWith({
    int? id,
    String? txnId,
    String? reason,
    DateTime? approvedAt,
  });
  @override
  Map<String, dynamic> toJson() {
    return {
      '__className__': 'ApprovalLog',
      if (id != null) 'id': id,
      'txnId': txnId,
      'reason': reason,
      'approvedAt': approvedAt.toJson(),
    };
  }

  @override
  Map<String, dynamic> toJsonForProtocol() {
    return {
      '__className__': 'ApprovalLog',
      if (id != null) 'id': id,
      'txnId': txnId,
      'reason': reason,
      'approvedAt': approvedAt.toJson(),
    };
  }

  @override
  String toString() {
    return _isc.SerializationManager.encode(this);
  }
}

class _Undefined {}

class _ApprovalLogImpl extends ApprovalLog {
  _ApprovalLogImpl({
    int? id,
    required String txnId,
    required String reason,
    required DateTime approvedAt,
  }) : super._(
         id: id,
         txnId: txnId,
         reason: reason,
         approvedAt: approvedAt,
       );

  /// Returns a shallow copy of this [ApprovalLog]
  /// with some or all fields replaced by the given arguments.
  @_isc.useResult
  @override
  ApprovalLog copyWith({
    Object? id = _Undefined,
    String? txnId,
    String? reason,
    DateTime? approvedAt,
  }) {
    return ApprovalLog(
      id: id is int? ? id : this.id,
      txnId: txnId ?? this.txnId,
      reason: reason ?? this.reason,
      approvedAt: approvedAt ?? this.approvedAt,
    );
  }
}
