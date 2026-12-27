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

/// Count of transactions sharing one reconciliation status.
abstract class StatusCount
    implements _isc.SerializableModel, _isc.ProtocolSerialization {
  StatusCount._({
    required this.status,
    required this.count,
  });

  factory StatusCount({
    required _i3ypmbm2.ReconStatus status,
    required int count,
  }) = _StatusCountImpl;

  factory StatusCount.fromJson(Map<String, dynamic> jsonSerialization) {
    return StatusCount(
      status: _i3ypmbm2.ReconStatus.fromJson(
        (jsonSerialization['status'] as String),
      ),
      count: jsonSerialization['count'] as int,
    );
  }

  _i3ypmbm2.ReconStatus status;

  int count;

  /// Returns a shallow copy of this [StatusCount]
  /// with some or all fields replaced by the given arguments.
  @_isc.useResult
  StatusCount copyWith({
    _i3ypmbm2.ReconStatus? status,
    int? count,
  });
  @override
  Map<String, dynamic> toJson() {
    return {
      '__className__': 'StatusCount',
      'status': status.toJson(),
      'count': count,
    };
  }

  @override
  Map<String, dynamic> toJsonForProtocol() {
    return {
      '__className__': 'StatusCount',
      'status': status.toJson(),
      'count': count,
    };
  }

  @override
  String toString() {
    return _isc.SerializationManager.encode(this);
  }
}

class _StatusCountImpl extends StatusCount {
  _StatusCountImpl({
    required _i3ypmbm2.ReconStatus status,
    required int count,
  }) : super._(
         status: status,
         count: count,
       );

  /// Returns a shallow copy of this [StatusCount]
  /// with some or all fields replaced by the given arguments.
  @_isc.useResult
  @override
  StatusCount copyWith({
    _i3ypmbm2.ReconStatus? status,
    int? count,
  }) {
    return StatusCount(
      status: status ?? this.status,
      count: count ?? this.count,
    );
  }
}
