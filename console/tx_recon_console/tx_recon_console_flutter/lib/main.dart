// Serverpod's Flutter packages still build on package:flutter/material.dart.
// ignore: deprecated_member_use
import 'package:flutter/material.dart';

import 'client.dart';
import 'screens/dashboard_screen.dart';
import 'screens/demo_screen.dart';
import 'screens/exceptions_screen.dart';

void main() async {
  WidgetsFlutterBinding.ensureInitialized();
  await initializeClient();
  runApp(const MyApp());
}

ThemeData _buildTheme(Brightness brightness) {
  return ThemeData(
    colorScheme: ColorScheme.fromSeed(
      seedColor: Colors.teal,
      brightness: brightness,
    ),
  );
}

class MyApp extends StatelessWidget {
  const MyApp({super.key});

  @override
  Widget build(BuildContext context) {
    return MaterialApp(
      title: 'tx-recon console',
      theme: _buildTheme(Brightness.light),
      darkTheme: _buildTheme(Brightness.dark),
      themeMode: ThemeMode.system,
      home: const ConsoleShell(),
    );
  }
}

/// Three-tab shell: overview, exception queue with approvals, demo matcher.
class ConsoleShell extends StatefulWidget {
  const ConsoleShell({super.key});

  @override
  State<ConsoleShell> createState() => _ConsoleShellState();
}

class _ConsoleShellState extends State<ConsoleShell> {
  int _index = 0;

  @override
  Widget build(BuildContext context) {
    final pages = [
      DashboardScreen(
        loadSummary: () => client.dashboard.summary(),
        loadExceptions: () async {
          final all = await client.transaction.list(
            status: null,
            limit: 200,
            offset: 0,
          );
          return all
              .where((t) => t.status.name.startsWith('EXCEPTION_'))
              .toList();
        },
      ),
      ExceptionsScreen(
        load: ({status}) =>
            client.transaction.list(status: status, limit: 200, offset: 0),
        approve: (txnId, reason) async {
          await client.approval.approve(txnId, reason);
        },
        loadHistory: (txnId) => client.approval.history(txnId),
      ),
      DemoScreen(runDemo: (csv) => client.recon.runDemo(csv)),
    ];
    return Scaffold(
      appBar: AppBar(title: const Text('tx-recon console')),
      body: pages[_index],
      bottomNavigationBar: NavigationBar(
        selectedIndex: _index,
        onDestinationSelected: (i) => setState(() => _index = i),
        destinations: const [
          NavigationDestination(
            icon: Icon(Icons.dashboard),
            label: 'Dashboard',
          ),
          NavigationDestination(
            icon: Icon(Icons.list_alt),
            label: 'Exceptions',
          ),
          NavigationDestination(icon: Icon(Icons.play_arrow), label: 'Demo'),
        ],
      ),
    );
  }
}
