import 'package:mqtt_client/mqtt_client.dart';
import 'package:mqtt_client/mqtt_server_client.dart';

MqttClient createPlatformMqttClient({
  required String broker,
  required String clientId,
  required int port,
}) {
  final client = MqttServerClient.withPort(broker, clientId, port);
  client.secure = true;
  return client;
}

String brokerDisplayLabel(String broker, int port) => '$broker:$port';
