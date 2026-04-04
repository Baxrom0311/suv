import 'package:flutter_test/flutter_test.dart';
import 'package:mobile/main.dart';

void main() {
  testWidgets('Dashboard smoke test', (WidgetTester tester) async {
    await tester.pumpWidget(const MyApp(autoConnect: false));

    expect(find.text('Avtomatik Suv Sathi Nazorati'), findsOneWidget);
    expect(
      find.text('Suv baki holati va rele boshqaruvi uchun MVP panel'),
      findsOneWidget,
    );
    expect(find.text('Birinchi telemetriya kutilmoqda'), findsWidgets);
  });
}
