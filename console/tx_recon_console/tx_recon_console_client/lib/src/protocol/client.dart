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
import 'dart:async' as _ida;
import 'package:http/http.dart' as _i85jenna;
import 'package:serverpod_client/serverpod_client.dart' as _isc;
import 'package:tx_recon_console_client/src/protocol/agent/priority_queue.dart'
    as _i4wr3xd1;
import 'package:tx_recon_console_client/src/protocol/recon/approval_log.dart'
    as _iv7am07a;
import 'package:tx_recon_console_client/src/protocol/recon/dashboard_summary.dart'
    as _i15n6z1y;
import 'package:tx_recon_console_client/src/protocol/recon/recon_status.dart'
    as _inpdmobd;
import 'package:tx_recon_console_client/src/protocol/recon/recon_transaction.dart'
    as _i1i9q8l3;
import 'package:tx_recon_console_client/src/protocol/recon/status_count.dart'
    as _i7jvmk5x;
import 'protocol.dart' as _il2as5qe;

/// Read-only advisory views from the agent roadmap. This endpoint never
/// inserts, updates or deletes reconciliation rows.
/// {@category Endpoint}
class EndpointAgent extends _isc.EndpointRef {
  EndpointAgent(_isc.EndpointCaller caller) : super(caller);

  @override
  String get name => 'agent';

  /// Deterministic review order over non-MATCHED transactions.
  _ida.Future<_i4wr3xd1.PriorityQueue> priority({required int limit}) =>
      caller.callServerEndpoint<_i4wr3xd1.PriorityQueue>(
        'agent',
        'priority',
        {'limit': limit},
      );
}

/// Maker-checker approvals recorded for the audit trail.
/// {@category Endpoint}
class EndpointApproval extends _isc.EndpointRef {
  EndpointApproval(_isc.EndpointCaller caller) : super(caller);

  @override
  String get name => 'approval';

  /// Records an approval for [txnId]. The reconciliation status is left as
  /// the matcher set it; the approval is an audit entry, not a re-match.
  _ida.Future<_iv7am07a.ApprovalLog> approve(
    String txnId,
    String reason,
  ) => caller.callServerEndpoint<_iv7am07a.ApprovalLog>(
    'approval',
    'approve',
    {
      'txnId': txnId,
      'reason': reason,
    },
  );

  _ida.Future<List<_iv7am07a.ApprovalLog>> history(String txnId) =>
      caller.callServerEndpoint<List<_iv7am07a.ApprovalLog>>(
        'approval',
        'history',
        {'txnId': txnId},
      );
}

/// KPI summary for the reconciliation dashboard.
/// {@category Endpoint}
class EndpointDashboard extends _isc.EndpointRef {
  EndpointDashboard(_isc.EndpointCaller caller) : super(caller);

  @override
  String get name => 'dashboard';

  _ida.Future<_i15n6z1y.DashboardSummary> summary() =>
      caller.callServerEndpoint<_i15n6z1y.DashboardSummary>(
        'dashboard',
        'summary',
        {},
      );

  /// Row counts per reconciliation status, busiest first.
  _ida.Future<List<_i7jvmk5x.StatusCount>> breakdown() =>
      caller.callServerEndpoint<List<_i7jvmk5x.StatusCount>>(
        'dashboard',
        'breakdown',
        {},
      );
}

/// Runs the demo matcher over an uploaded settlement CSV.
/// {@category Endpoint}
class EndpointRecon extends _isc.EndpointRef {
  EndpointRecon(_isc.EndpointCaller caller) : super(caller);

  @override
  String get name => 'recon';

  /// Classifies settlement rows against the stored webhooks with the same
  /// fee math as the pipeline, then upserts the results as demo rows.
  _ida.Future<_i15n6z1y.DashboardSummary> runDemo(String settlementCsv) =>
      caller.callServerEndpoint<_i15n6z1y.DashboardSummary>(
        'recon',
        'runDemo',
        {'settlementCsv': settlementCsv},
      );
}

/// Read access to the reconciliation queue.
/// {@category Endpoint}
class EndpointTransaction extends _isc.EndpointRef {
  EndpointTransaction(_isc.EndpointCaller caller) : super(caller);

  @override
  String get name => 'transaction';

  /// One page of reconciled transactions, newest first.
  _ida.Future<List<_i1i9q8l3.ReconTransaction>> list({
    _inpdmobd.ReconStatus? status,
    required int limit,
    required int offset,
  }) => caller.callServerEndpoint<List<_i1i9q8l3.ReconTransaction>>(
    'transaction',
    'list',
    {
      'status': status,
      'limit': limit,
      'offset': offset,
    },
  );

  /// Newest exception rows across every EXCEPTION_* status.
  _ida.Future<List<_i1i9q8l3.ReconTransaction>> recentExceptions({
    required int limit,
  }) => caller.callServerEndpoint<List<_i1i9q8l3.ReconTransaction>>(
    'transaction',
    'recentExceptions',
    {'limit': limit},
  );

  _ida.Future<_i1i9q8l3.ReconTransaction?> detail(String txnId) =>
      caller.callServerEndpoint<_i1i9q8l3.ReconTransaction?>(
        'transaction',
        'detail',
        {'txnId': txnId},
      );
}

class Client extends _isc.ServerpodClientShared {
  Client(
    String host, {
    dynamic securityContext,
    Duration? streamingConnectionTimeout,
    Duration? connectionTimeout,
    Function(
      _isc.MethodCallContext,
      Object,
      StackTrace,
    )?
    onFailedCall,
    Function(_isc.MethodCallContext)? onSucceededCall,
    bool? disconnectStreamsOnLostInternetConnection,
    _i85jenna.Client? httpClientOverride,
  }) : super(
         host,
         _il2as5qe.Protocol(),
         securityContext: securityContext,
         streamingConnectionTimeout: streamingConnectionTimeout,
         connectionTimeout: connectionTimeout,
         onFailedCall: onFailedCall,
         onSucceededCall: onSucceededCall,
         disconnectStreamsOnLostInternetConnection:
             disconnectStreamsOnLostInternetConnection,
         httpClientOverride: httpClientOverride,
       );

  late final EndpointAgent agent = EndpointAgent(this);

  late final EndpointApproval approval = EndpointApproval(this);

  late final EndpointDashboard dashboard = EndpointDashboard(this);

  late final EndpointRecon recon = EndpointRecon(this);

  late final EndpointTransaction transaction = EndpointTransaction(this);

  @override
  Map<String, _isc.EndpointRef> get endpointRefLookup => {
    'agent': agent,
    'approval': approval,
    'dashboard': dashboard,
    'recon': recon,
    'transaction': transaction,
  };

  @override
  Map<String, _isc.ModuleEndpointCaller> get moduleLookup => {};
}
