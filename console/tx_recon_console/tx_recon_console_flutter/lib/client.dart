import 'dart:async';

import 'package:serverpod_flutter/serverpod_flutter.dart';
import 'package:tx_recon_console_client/tx_recon_console_client.dart';

/// Derives the Serverpod Cloud API URL from a page served on the web host.
///
/// Cloud serves the web app at `https://<id>.serverpod.space/` and the API
/// at `https://<id>.api.serverpod.space/`. Returns null for local or custom
/// hosts so the configured server URL is used instead.
String? deriveCloudApiUrl(Uri base) {
  final labels = base.host.split('.');
  // Web host: <id>.serverpod.space (3 labels). API host has 4.
  if (labels.length != 3 || labels[1] != 'serverpod' || labels[2] != 'space') {
    return null;
  }
  return 'https://${labels[0]}.api.serverpod.space/';
}

// When you are running the app on a physical device, you need to set the
// server URL to the IP address of your computer. You can find the IP
// address by running `ipconfig` on Windows or `ifconfig` on Mac/Linux.
//
// You can set the variable when running or building your app like this:
// E.g. `flutter run --dart-define=SERVER_URL=https://api.example.com/`.
//
// Otherwise, the server URL is fetched from the assets/config.json file or
// defaults to http://$localhost:8080/ if not found. A SERVER_URL dart-define
// always wins; on Serverpod Cloud the API host is derived from the page host.
Future<String> resolveServerUrl() async {
  const fromDefine = String.fromEnvironment('SERVER_URL');
  if (fromDefine.isNotEmpty) return fromDefine;
  return deriveCloudApiUrl(Uri.base) ?? await getServerUrl();
}

final serverUrl = resolveServerUrl();

/// Sets up a global client object that can be used to talk to the server from
/// anywhere in our app. The client is generated from your server code
/// and is set up to connect to a Serverpod running on a local server on
/// the default port. You will need to modify this to connect to staging or
/// production servers.
/// In a larger app, you may want to use the dependency injection of your choice
/// instead of using a global client object. This is just a simple example.
late final Client client;

Future<void> initializeClient() async {
  client = Client(await serverUrl)
    ..connectivityMonitor = FlutterConnectivityMonitor();
}
