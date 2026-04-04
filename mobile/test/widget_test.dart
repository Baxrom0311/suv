import 'package:flutter_test/flutter_test.dart';
import 'package:mobile/main.dart';

void main() {
  testWidgets('Dashboard smoke test', (WidgetTester tester) async {
    await tester.pumpWidget(const MyApp(autoConnect: false));

    expect(find.text('Automatic Water Level Monitoring'), findsOneWidget);
    expect(find.text('MQTT Connection'), findsOneWidget);
    expect(find.text('DISCONNECTED'), findsOneWidget);
  });
}
