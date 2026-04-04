import 'package:mqtt_client/mqtt_browser_client.dart';
import 'package:mqtt_client/mqtt_client.dart';

const String _webSocketBroker = 'wss://mqtt.boos.uz/mqtt';

MqttClient createPlatformMqttClient({
  required String broker,
  required String clientId,
  required int port,
}) {
  final client = MqttBrowserClient.withPort(_webSocketBroker, clientId, port);
  client.websocketProtocols = MqttClientConstants.protocolsSingleDefault;
  return client;
}

String brokerDisplayLabel(String broker, int port) => '$_webSocketBroker:$port';
