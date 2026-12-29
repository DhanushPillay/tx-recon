// ignore: deprecated_member_use
import 'package:flutter/material.dart';
import 'package:tx_recon_console_client/tx_recon_console_client.dart';

import 'client.dart';
import 'screens/about_screen.dart';
import 'screens/benchmarks_screen.dart';
import 'screens/dashboard_screen.dart';
import 'screens/demo_screen.dart';
import 'screens/exceptions_screen.dart';
import 'screens/priority_screen.dart';
import 'theme.dart';

Future<void> main() async {
  WidgetsFlutterBinding.ensureInitialized();
  await initializeClient();
  runApp(const MyApp());
}

class MyApp extends StatelessWidget {
  const MyApp({super.key});

  @override
  Widget build(BuildContext context) {
    return MaterialApp(
      title: 'tx-recon console',
      debugShowCheckedModeBanner: false,
      theme: buildConsoleTheme(),
      themeMode: ThemeMode.dark,
      home: const ConsoleShell(),
    );
  }
}

/// Six destinations: sidebar on desktop, bottom bar on phones.
class ConsoleShell extends StatefulWidget {
  const ConsoleShell({super.key});

  @override
  State<ConsoleShell> createState() => _ConsoleShellState();
}

class _ConsoleShellState extends State<ConsoleShell> {
  int _index = 0;
  ReconStatus? _exceptionsFilter;
  int _exceptionsRequest = 0;

  void _openExceptions(ReconStatus? status) {
    setState(() {
      _exceptionsFilter = status;
      _exceptionsRequest++;
      _index = 1;
    });
  }

  List<Widget> _pages() {
    return [
      DashboardScreen(
        loadSummary: () => client.dashboard.summary(),
        loadBreakdown: () => client.dashboard.breakdown(),
        loadRecent: () => client.transaction.recentExceptions(limit: 6),
        onOpenExceptions: _openExceptions,
      ),
      ExceptionsScreen(
        key: ValueKey('exceptions-$_exceptionsRequest'),
        initialStatus: _exceptionsFilter,
        load: ({status}) =>
            client.transaction.list(status: status, limit: 200, offset: 0),
        loadCounts: () => client.dashboard.breakdown(),
        approve: (txnId, reason) async {
          await client.approval.approve(txnId, reason);
        },
        loadHistory: (txnId) => client.approval.history(txnId),
      ),
      DemoScreen(
        runDemo: (csv) => client.recon.runDemo(csv),
        onOpenExceptions: () => _openExceptions(null),
      ),
      PriorityScreen(
        load: () => client.agent.priority(limit: 25),
      ),
      const AboutScreen(),
      const BenchmarksScreen(),
    ];
  }

  @override
  Widget build(BuildContext context) {
    final pages = _pages();
    return LayoutBuilder(
      builder: (context, constraints) {
        if (constraints.maxWidth >= 960) {
          return Scaffold(
            body: Row(
              children: [
                _Sidebar(
                  selectedIndex: _index,
                  onSelect: (i) => setState(() => _index = i),
                ),
                Expanded(child: pages[_index]),
              ],
            ),
          );
        }
        return Scaffold(
          body: pages[_index],
          bottomNavigationBar: NavigationBar(
            selectedIndex: _index,
            onDestinationSelected: (i) => setState(() => _index = i),
            destinations: const [
              NavigationDestination(
                icon: Icon(Icons.space_dashboard_outlined),
                selectedIcon: Icon(Icons.space_dashboard),
                label: 'Dashboard',
              ),
              NavigationDestination(
                icon: Icon(Icons.report_problem_outlined),
                selectedIcon: Icon(Icons.report_problem),
                label: 'Exceptions',
              ),
              NavigationDestination(
                icon: Icon(Icons.science_outlined),
                selectedIcon: Icon(Icons.science),
                label: 'Demo',
              ),
              NavigationDestination(
                icon: Icon(Icons.low_priority_outlined),
                selectedIcon: Icon(Icons.low_priority),
                label: 'Priority',
              ),
              NavigationDestination(
                icon: Icon(Icons.info_outline),
                selectedIcon: Icon(Icons.info),
                label: 'About',
              ),
              NavigationDestination(
                icon: Icon(Icons.bar_chart_outlined),
                selectedIcon: Icon(Icons.bar_chart),
                label: 'Benchmarks',
              ),
            ],
          ),
        );
      },
    );
  }
}

class _Sidebar extends StatelessWidget {
  const _Sidebar({required this.selectedIndex, required this.onSelect});

  final int selectedIndex;
  final ValueChanged<int> onSelect;

  @override
  Widget build(BuildContext context) {
    return Container(
      width: 236,
      decoration: const BoxDecoration(
        color: ConsoleColors.surface,
        border: Border(right: BorderSide(color: ConsoleColors.border)),
      ),
      padding: const EdgeInsets.fromLTRB(16, 24, 16, 20),
      child: Column(
        crossAxisAlignment: CrossAxisAlignment.start,
        children: [
          Padding(
            padding: const EdgeInsets.symmetric(horizontal: 8),
            child: Row(
              children: [
                Container(
                  width: 34,
                  height: 34,
                  decoration: BoxDecoration(
                    color: ConsoleColors.accent.withValues(alpha: 0.14),
                    borderRadius: BorderRadius.circular(9),
                  ),
                  child: const Icon(
                    Icons.compare_arrows,
                    color: ConsoleColors.accent,
                    size: 20,
                  ),
                ),
                const SizedBox(width: 10),
                const Expanded(
                  child: Column(
                    crossAxisAlignment: CrossAxisAlignment.start,
                    children: [
                      Text(
                        'tx-recon',
                        style: TextStyle(
                          fontSize: 16,
                          fontWeight: FontWeight.w700,
                        ),
                      ),
                      Text(
                        'reconciliation console',
                        overflow: TextOverflow.ellipsis,
                        style: TextStyle(
                          fontSize: 11,
                          color: ConsoleColors.textMuted,
                        ),
                      ),
                    ],
                  ),
                ),
              ],
            ),
          ),
          const SizedBox(height: 28),
          _SidebarItem(
            icon: Icons.space_dashboard_outlined,
            label: 'Dashboard',
            selected: selectedIndex == 0,
            onTap: () => onSelect(0),
          ),
          const SizedBox(height: 4),
          _SidebarItem(
            icon: Icons.report_problem_outlined,
            label: 'Exceptions',
            selected: selectedIndex == 1,
            onTap: () => onSelect(1),
          ),
          const SizedBox(height: 4),
          _SidebarItem(
            icon: Icons.science_outlined,
            label: 'Demo matcher',
            selected: selectedIndex == 2,
            onTap: () => onSelect(2),
          ),
          const SizedBox(height: 4),
          _SidebarItem(
            icon: Icons.low_priority_outlined,
            label: 'Review priority',
            selected: selectedIndex == 3,
            onTap: () => onSelect(3),
          ),
          const SizedBox(height: 4),
          _SidebarItem(
            icon: Icons.info_outline,
            label: 'About this project',
            selected: selectedIndex == 4,
            onTap: () => onSelect(4),
          ),
          const SizedBox(height: 4),
          _SidebarItem(
            icon: Icons.bar_chart_outlined,
            label: 'Benchmarks',
            selected: selectedIndex == 5,
            onTap: () => onSelect(5),
          ),
          const Spacer(),
          const Padding(
            padding: EdgeInsets.symmetric(horizontal: 8),
            child: Column(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                Text(
                  'Synthetic seed data',
                  style: TextStyle(
                    fontSize: 12,
                    fontWeight: FontWeight.w600,
                    color: ConsoleColors.textMuted,
                  ),
                ),
                SizedBox(height: 2),
                Text(
                  'Generated settlements only; no production or third-party '
                  'records.',
                  style: TextStyle(
                    fontSize: 11,
                    color: ConsoleColors.textMuted,
                    height: 1.4,
                  ),
                ),
              ],
            ),
          ),
        ],
      ),
    );
  }
}

class _SidebarItem extends StatelessWidget {
  const _SidebarItem({
    required this.icon,
    required this.label,
    required this.selected,
    required this.onTap,
  });

  final IconData icon;
  final String label;
  final bool selected;
  final VoidCallback onTap;

  @override
  Widget build(BuildContext context) {
    final color = selected ? ConsoleColors.accent : ConsoleColors.textMuted;
    return Semantics(
      selected: selected,
      button: true,
      child: Material(
        color: selected
            ? ConsoleColors.accent.withValues(alpha: 0.10)
            : Colors.transparent,
        borderRadius: BorderRadius.circular(8),
        child: InkWell(
          borderRadius: BorderRadius.circular(8),
          hoverColor: ConsoleColors.surfaceRaised,
          onTap: onTap,
          child: Padding(
            padding: const EdgeInsets.symmetric(horizontal: 12, vertical: 11),
            child: Row(
              children: [
                Icon(icon, size: 19, color: color),
                const SizedBox(width: 10),
                Expanded(
                  child: Text(
                    label,
                    overflow: TextOverflow.ellipsis,
                    style: TextStyle(
                      fontSize: 14,
                      fontWeight: selected ? FontWeight.w600 : FontWeight.w500,
                      color: selected
                          ? ConsoleColors.text
                          : ConsoleColors.textMuted,
                    ),
                  ),
                ),
              ],
            ),
          ),
        ),
      ),
    );
  }
}
