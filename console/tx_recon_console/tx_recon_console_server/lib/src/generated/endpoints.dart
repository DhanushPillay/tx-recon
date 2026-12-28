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
import 'package:serverpod/serverpod.dart' as _is;
import 'package:tx_recon_console_server/src/generated/recon/recon_status.dart'
    as _ibnpjnqr;
import '../endpoints/agent_endpoint.dart' as _ik1xrao3;
import '../endpoints/approval_endpoint.dart' as _ilu0xghs;
import '../endpoints/dashboard_endpoint.dart' as _ibmx856o;
import '../endpoints/recon_endpoint.dart' as _i5dshnwc;
import '../endpoints/transaction_endpoint.dart' as _iyokctnp;

class Endpoints extends _is.EndpointDispatch {
  @override
  void initializeEndpoints(_is.Server server) {
    initializeOwnEndpoints(server);
  }

  @override
  void initializeOwnEndpoints(_is.Server server) {
    var endpoints = <String, _is.Endpoint>{
      'agent': _ik1xrao3.AgentEndpoint()
        ..initialize(
          server,
          'agent',
          null,
        ),
      'approval': _ilu0xghs.ApprovalEndpoint()
        ..initialize(
          server,
          'approval',
          null,
        ),
      'dashboard': _ibmx856o.DashboardEndpoint()
        ..initialize(
          server,
          'dashboard',
          null,
        ),
      'recon': _i5dshnwc.ReconEndpoint()
        ..initialize(
          server,
          'recon',
          null,
        ),
      'transaction': _iyokctnp.TransactionEndpoint()
        ..initialize(
          server,
          'transaction',
          null,
        ),
    };
    connectors['agent'] = _is.EndpointConnector(
      name: 'agent',
      endpoint: endpoints['agent']!,
      methodConnectors: {
        'priority': _is.MethodConnector(
          name: 'priority',
          params: {
            'limit': _is.ParameterDescription(
              name: 'limit',
              type: _is.getType<int>(),
              nullable: false,
            ),
          },
          call:
              (
                _is.Session session,
                Map<String, dynamic> params,
              ) async =>
                  (endpoints['agent'] as _ik1xrao3.AgentEndpoint).priority(
                    session,
                    limit: params['limit'],
                  ),
        ),
      },
    );
    connectors['approval'] = _is.EndpointConnector(
      name: 'approval',
      endpoint: endpoints['approval']!,
      methodConnectors: {
        'approve': _is.MethodConnector(
          name: 'approve',
          params: {
            'txnId': _is.ParameterDescription(
              name: 'txnId',
              type: _is.getType<String>(),
              nullable: false,
            ),
            'reason': _is.ParameterDescription(
              name: 'reason',
              type: _is.getType<String>(),
              nullable: false,
            ),
          },
          call:
              (
                _is.Session session,
                Map<String, dynamic> params,
              ) async =>
                  (endpoints['approval'] as _ilu0xghs.ApprovalEndpoint).approve(
                    session,
                    params['txnId'],
                    params['reason'],
                  ),
        ),
        'history': _is.MethodConnector(
          name: 'history',
          params: {
            'txnId': _is.ParameterDescription(
              name: 'txnId',
              type: _is.getType<String>(),
              nullable: false,
            ),
          },
          call:
              (
                _is.Session session,
                Map<String, dynamic> params,
              ) async =>
                  (endpoints['approval'] as _ilu0xghs.ApprovalEndpoint).history(
                    session,
                    params['txnId'],
                  ),
        ),
      },
    );
    connectors['dashboard'] = _is.EndpointConnector(
      name: 'dashboard',
      endpoint: endpoints['dashboard']!,
      methodConnectors: {
        'summary': _is.MethodConnector(
          name: 'summary',
          params: {},
          call:
              (
                _is.Session session,
                Map<String, dynamic> params,
              ) async => (endpoints['dashboard'] as _ibmx856o.DashboardEndpoint)
                  .summary(session),
        ),
        'breakdown': _is.MethodConnector(
          name: 'breakdown',
          params: {},
          call:
              (
                _is.Session session,
                Map<String, dynamic> params,
              ) async => (endpoints['dashboard'] as _ibmx856o.DashboardEndpoint)
                  .breakdown(session),
        ),
      },
    );
    connectors['recon'] = _is.EndpointConnector(
      name: 'recon',
      endpoint: endpoints['recon']!,
      methodConnectors: {
        'runDemo': _is.MethodConnector(
          name: 'runDemo',
          params: {
            'settlementCsv': _is.ParameterDescription(
              name: 'settlementCsv',
              type: _is.getType<String>(),
              nullable: false,
            ),
          },
          call:
              (
                _is.Session session,
                Map<String, dynamic> params,
              ) async =>
                  (endpoints['recon'] as _i5dshnwc.ReconEndpoint).runDemo(
                    session,
                    params['settlementCsv'],
                  ),
        ),
      },
    );
    connectors['transaction'] = _is.EndpointConnector(
      name: 'transaction',
      endpoint: endpoints['transaction']!,
      methodConnectors: {
        'list': _is.MethodConnector(
          name: 'list',
          params: {
            'status': _is.ParameterDescription(
              name: 'status',
              type: _is.getType<_ibnpjnqr.ReconStatus?>(),
              nullable: true,
            ),
            'limit': _is.ParameterDescription(
              name: 'limit',
              type: _is.getType<int>(),
              nullable: false,
            ),
            'offset': _is.ParameterDescription(
              name: 'offset',
              type: _is.getType<int>(),
              nullable: false,
            ),
          },
          call:
              (
                _is.Session session,
                Map<String, dynamic> params,
              ) async =>
                  (endpoints['transaction'] as _iyokctnp.TransactionEndpoint)
                      .list(
                        session,
                        status: params['status'],
                        limit: params['limit'],
                        offset: params['offset'],
                      ),
        ),
        'recentExceptions': _is.MethodConnector(
          name: 'recentExceptions',
          params: {
            'limit': _is.ParameterDescription(
              name: 'limit',
              type: _is.getType<int>(),
              nullable: false,
            ),
          },
          call:
              (
                _is.Session session,
                Map<String, dynamic> params,
              ) async =>
                  (endpoints['transaction'] as _iyokctnp.TransactionEndpoint)
                      .recentExceptions(
                        session,
                        limit: params['limit'],
                      ),
        ),
        'detail': _is.MethodConnector(
          name: 'detail',
          params: {
            'txnId': _is.ParameterDescription(
              name: 'txnId',
              type: _is.getType<String>(),
              nullable: false,
            ),
          },
          call:
              (
                _is.Session session,
                Map<String, dynamic> params,
              ) async =>
                  (endpoints['transaction'] as _iyokctnp.TransactionEndpoint)
                      .detail(
                        session,
                        params['txnId'],
                      ),
        ),
      },
    );
  }
}
