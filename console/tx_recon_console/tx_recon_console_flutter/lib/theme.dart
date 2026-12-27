// ignore: deprecated_member_use
import 'package:flutter/material.dart';

/// Console palette: ink surfaces, muted slate text, one mint accent for
/// interactive emphasis, semantic colours reserved for status.
abstract final class ConsoleColors {
  static const bg = Color(0xFF0B0F14);
  static const surface = Color(0xFF11171F);
  static const surfaceRaised = Color(0xFF16202B);
  static const border = Color(0xFF223041);
  static const borderStrong = Color(0xFF32475C);
  static const text = Color(0xFFE7EDF4);
  static const textMuted = Color(0xFF8FA3B8);
  static const accent = Color(0xFF2DD4A7);
  static const onAccent = Color(0xFF04231B);
  static const success = Color(0xFF3DD68C);
  static const warning = Color(0xFFF0B429);
  static const danger = Color(0xFFF26B6B);
  static const info = Color(0xFF6CB4FF);
}

/// Page padding that tightens on narrow screens.
EdgeInsets consolePagePadding(BuildContext context) {
  return MediaQuery.sizeOf(context).width >= 700
      ? const EdgeInsets.all(32)
      : const EdgeInsets.all(16);
}

ThemeData buildConsoleTheme() {
  final base = ThemeData(
    useMaterial3: true,
    brightness: Brightness.dark,
    scaffoldBackgroundColor: ConsoleColors.bg,
    colorScheme: const ColorScheme.dark(
      primary: ConsoleColors.accent,
      onPrimary: ConsoleColors.onAccent,
      secondary: ConsoleColors.info,
      onSecondary: ConsoleColors.bg,
      surface: ConsoleColors.surface,
      onSurface: ConsoleColors.text,
      error: ConsoleColors.danger,
      onError: ConsoleColors.bg,
      outline: ConsoleColors.border,
      outlineVariant: ConsoleColors.border,
    ),
  );
  final text = base.textTheme.apply(
    bodyColor: ConsoleColors.text,
    displayColor: ConsoleColors.text,
  );
  return base.copyWith(
    textTheme: text,
    dividerTheme: const DividerThemeData(
      color: ConsoleColors.border,
      thickness: 1,
      space: 1,
    ),
    cardTheme: CardThemeData(
      color: ConsoleColors.surface,
      elevation: 0,
      margin: EdgeInsets.zero,
      shape: RoundedRectangleBorder(
        borderRadius: BorderRadius.circular(12),
        side: const BorderSide(color: ConsoleColors.border),
      ),
    ),
    dialogTheme: DialogThemeData(
      backgroundColor: ConsoleColors.surface,
      surfaceTintColor: Colors.transparent,
      elevation: 0,
      shape: RoundedRectangleBorder(
        borderRadius: BorderRadius.circular(14),
        side: const BorderSide(color: ConsoleColors.border),
      ),
      titleTextStyle: text.titleLarge?.copyWith(
        fontSize: 18,
        fontWeight: FontWeight.w600,
        color: ConsoleColors.text,
      ),
      contentTextStyle: text.bodyMedium?.copyWith(color: ConsoleColors.text),
    ),
    filledButtonTheme: FilledButtonThemeData(
      style: FilledButton.styleFrom(
        backgroundColor: ConsoleColors.accent,
        foregroundColor: ConsoleColors.onAccent,
        disabledBackgroundColor: ConsoleColors.border,
        disabledForegroundColor: ConsoleColors.textMuted,
        padding: const EdgeInsets.symmetric(horizontal: 18, vertical: 14),
        shape: RoundedRectangleBorder(borderRadius: BorderRadius.circular(8)),
        textStyle: const TextStyle(fontSize: 14, fontWeight: FontWeight.w600),
      ),
    ),
    outlinedButtonTheme: OutlinedButtonThemeData(
      style: OutlinedButton.styleFrom(
        foregroundColor: ConsoleColors.text,
        disabledForegroundColor: ConsoleColors.textMuted,
        side: const BorderSide(color: ConsoleColors.borderStrong),
        padding: const EdgeInsets.symmetric(horizontal: 18, vertical: 14),
        shape: RoundedRectangleBorder(borderRadius: BorderRadius.circular(8)),
        textStyle: const TextStyle(fontSize: 14, fontWeight: FontWeight.w600),
      ),
    ),
    textButtonTheme: TextButtonThemeData(
      style: TextButton.styleFrom(
        foregroundColor: ConsoleColors.accent,
        disabledForegroundColor: ConsoleColors.textMuted,
        padding: const EdgeInsets.symmetric(horizontal: 12, vertical: 10),
        shape: RoundedRectangleBorder(borderRadius: BorderRadius.circular(8)),
        textStyle: const TextStyle(fontSize: 14, fontWeight: FontWeight.w600),
      ),
    ),
    inputDecorationTheme: const InputDecorationThemeData(
      filled: true,
      fillColor: ConsoleColors.bg,
      labelStyle: TextStyle(color: ConsoleColors.textMuted),
      floatingLabelStyle: TextStyle(color: ConsoleColors.accent),
      hintStyle: TextStyle(color: ConsoleColors.textMuted),
      contentPadding: EdgeInsets.all(14),
      enabledBorder: OutlineInputBorder(
        borderRadius: BorderRadius.all(Radius.circular(8)),
        borderSide: BorderSide(color: ConsoleColors.border),
      ),
      focusedBorder: OutlineInputBorder(
        borderRadius: BorderRadius.all(Radius.circular(8)),
        borderSide: BorderSide(color: ConsoleColors.accent, width: 1.5),
      ),
      errorBorder: OutlineInputBorder(
        borderRadius: BorderRadius.all(Radius.circular(8)),
        borderSide: BorderSide(color: ConsoleColors.danger),
      ),
    ),
    navigationBarTheme: NavigationBarThemeData(
      backgroundColor: ConsoleColors.surface,
      surfaceTintColor: Colors.transparent,
      indicatorColor: ConsoleColors.accent.withValues(alpha: 0.16),
      labelTextStyle: WidgetStateProperty.resolveWith(
        (states) => TextStyle(
          fontSize: 12,
          fontWeight: states.contains(WidgetState.selected)
              ? FontWeight.w600
              : FontWeight.w500,
          color: states.contains(WidgetState.selected)
              ? ConsoleColors.text
              : ConsoleColors.textMuted,
        ),
      ),
      iconTheme: WidgetStateProperty.resolveWith(
        (states) => IconThemeData(
          color: states.contains(WidgetState.selected)
              ? ConsoleColors.accent
              : ConsoleColors.textMuted,
        ),
      ),
    ),
    progressIndicatorTheme: const ProgressIndicatorThemeData(
      color: ConsoleColors.accent,
      linearTrackColor: ConsoleColors.border,
    ),
    snackBarTheme: SnackBarThemeData(
      backgroundColor: ConsoleColors.surfaceRaised,
      contentTextStyle: const TextStyle(color: ConsoleColors.text),
      behavior: SnackBarBehavior.floating,
      shape: RoundedRectangleBorder(
        borderRadius: BorderRadius.circular(8),
        side: const BorderSide(color: ConsoleColors.border),
      ),
    ),
    tooltipTheme: TooltipThemeData(
      decoration: BoxDecoration(
        color: ConsoleColors.surfaceRaised,
        borderRadius: BorderRadius.circular(6),
        border: Border.all(color: ConsoleColors.border),
      ),
      textStyle: const TextStyle(color: ConsoleColors.text, fontSize: 12),
    ),
    scrollbarTheme: ScrollbarThemeData(
      thumbColor: WidgetStateProperty.all(ConsoleColors.borderStrong),
      radius: const Radius.circular(4),
      thickness: WidgetStateProperty.all(6),
    ),
  );
}
