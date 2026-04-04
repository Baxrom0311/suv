import 'dart:async';
import 'dart:convert';

import 'package:flutter/material.dart';
import 'package:flutter_local_notifications/flutter_local_notifications.dart';
import 'package:mqtt_client/mqtt_client.dart';

import 'mqtt_client_factory.dart';

const String _broker = 'mqtt.boos.uz';
const int _port = 443;
const String _telemetryTopic = 'suv/sath';
const String _controlTopic = 'suv/control';
const int _defaultRelayThreshold = 30;

final FlutterLocalNotificationsPlugin _notificationsPlugin =
    FlutterLocalNotificationsPlugin();

const AndroidNotificationChannel _alertChannel = AndroidNotificationChannel(
  'water_level_alerts',
  'Water Level Alerts',
  description: 'Threshold alerts for LOW and HIGH water levels',
  importance: Importance.max,
);

Future<void> main() async {
  WidgetsFlutterBinding.ensureInitialized();
  await NotificationService.instance.initialize();
  runApp(const MyApp());
}

class MyApp extends StatelessWidget {
  const MyApp({super.key, this.autoConnect = true});

  final bool autoConnect;

  @override
  Widget build(BuildContext context) {
    return MaterialApp(
      title: 'Automatic Water Level Monitoring',
      debugShowCheckedModeBanner: false,
      themeMode: ThemeMode.system,
      theme: _buildTheme(Brightness.light),
      darkTheme: _buildTheme(Brightness.dark),
      home: WaterLevelDashboard(autoConnect: autoConnect),
    );
  }

  ThemeData _buildTheme(Brightness brightness) {
    final scheme = ColorScheme.fromSeed(
      seedColor: const Color(0xFF127C7E),
      brightness: brightness,
    );

    return ThemeData(
      useMaterial3: true,
      colorScheme: scheme,
      scaffoldBackgroundColor: brightness == Brightness.dark
          ? const Color(0xFF07161B)
          : const Color(0xFFF3FBFB),
      appBarTheme: AppBarTheme(
        backgroundColor: Colors.transparent,
        foregroundColor: scheme.onSurface,
        elevation: 0,
        centerTitle: false,
      ),
      cardTheme: CardThemeData(
        elevation: 0,
        color: brightness == Brightness.dark
            ? const Color(0xFF0F2328)
            : Colors.white,
        shape: RoundedRectangleBorder(borderRadius: BorderRadius.circular(28)),
      ),
    );
  }
}

class WaterLevelDashboard extends StatefulWidget {
  const WaterLevelDashboard({super.key, this.autoConnect = true});

  final bool autoConnect;

  @override
  State<WaterLevelDashboard> createState() => _WaterLevelDashboardState();
}

class _WaterLevelDashboardState extends State<WaterLevelDashboard> {
  late final MqttClient _client;
  StreamSubscription<List<MqttReceivedMessage<MqttMessage>>>? _updatesSub;
  Timer? _reconnectTimer;

  WaterReading? _reading;
  BrokerConnectionStatus _connectionStatus =
      BrokerConnectionStatus.disconnected;
  String? _lastError;
  String? _lastNotifiedStatus;
  int _draftThreshold = _defaultRelayThreshold;
  bool _draftManualRelay = false;
  RelayControlMode _draftMode = RelayControlMode.auto;
  bool _isThresholdDirty = false;
  bool _isManualRelayDirty = false;
  bool _isModeDirty = false;
  bool _isConnecting = false;
  bool _isDisposing = false;
  bool _isPublishingControl = false;

  @override
  void initState() {
    super.initState();
    _configureClient();

    if (widget.autoConnect) {
      unawaited(_connect());
      _reconnectTimer = Timer.periodic(const Duration(seconds: 5), (_) {
        if (_connectionStatus != BrokerConnectionStatus.connected) {
          unawaited(_connect());
        }
      });
    }
  }

  void _configureClient() {
    final clientId =
        'flutter-water-${DateTime.now().millisecondsSinceEpoch.toRadixString(16)}';

    final client = createPlatformMqttClient(
      broker: _broker,
      clientId: clientId,
      port: _port,
    );

    client
      ..logging(on: false)
      ..keepAlivePeriod = 30
      ..autoReconnect = true
      ..resubscribeOnAutoReconnect = false
      ..onConnected = _onConnected
      ..onDisconnected = _onDisconnected
      ..onSubscribed = _onSubscribed
      ..pongCallback = _onPong
      ..setProtocolV311()
      ..connectionMessage = MqttConnectMessage()
          .withClientIdentifier(clientId)
          .startClean()
          .withWillQos(MqttQos.atMostOnce);

    _client = client;
  }

  Future<void> _connect() async {
    if (_isConnecting ||
        _client.connectionStatus?.state == MqttConnectionState.connected) {
      return;
    }

    setState(() {
      _isConnecting = true;
      _connectionStatus = BrokerConnectionStatus.connecting;
      _lastError = null;
    });

    try {
      await _client.connect();
    } catch (error) {
      _client.disconnect();
      if (!mounted) {
        return;
      }
      setState(() {
        _connectionStatus = BrokerConnectionStatus.disconnected;
        _lastError = 'MQTT connection failed: $error';
      });
    } finally {
      if (mounted) {
        setState(() {
          _isConnecting = false;
        });
      }
    }

    if (_client.connectionStatus?.state != MqttConnectionState.connected &&
        mounted) {
      setState(() {
        _connectionStatus = BrokerConnectionStatus.disconnected;
        _lastError =
            'Broker responded with state: '
            '${_client.connectionStatus?.state.name ?? 'unknown'}';
      });
    }
  }

  void _onConnected() {
    if (!mounted) {
      return;
    }

    setState(() {
      _connectionStatus = BrokerConnectionStatus.connected;
      _lastError = null;
    });

    _client.subscribe(_telemetryTopic, MqttQos.atLeastOnce);
    _updatesSub?.cancel();
    _updatesSub = _client.updates?.listen(_handleMessages);
  }

  void _onDisconnected() {
    if (_isDisposing || !mounted) {
      return;
    }

    setState(() {
      _connectionStatus = BrokerConnectionStatus.disconnected;
    });
  }

  void _onSubscribed(String topic) {
    debugPrint('Subscribed to $topic');
  }

  void _onPong() {
    debugPrint('MQTT broker pong received');
  }

  void _handleMessages(List<MqttReceivedMessage<MqttMessage>> messages) {
    for (final message in messages) {
      final publishMessage = message.payload as MqttPublishMessage;
      final payload = MqttPublishPayload.bytesToStringAsString(
        publishMessage.payload.message,
      );

      try {
        final decoded = jsonDecode(payload);
        if (decoded is! Map) {
          throw const FormatException('Invalid JSON payload');
        }

        final reading = WaterReading.fromJson(
          Map<String, dynamic>.from(decoded),
        );

        if (!mounted) {
          return;
        }

        final shouldAcceptThreshold =
            !_isThresholdDirty || reading.threshold == _draftThreshold;
        final shouldAcceptManualRelay =
            !_isManualRelayDirty || reading.manualRelay == _draftManualRelay;
        final shouldAcceptMode =
            !_isModeDirty || reading.relayMode == _draftMode;

        setState(() {
          _reading = reading;

          if (shouldAcceptThreshold) {
            _draftThreshold = reading.threshold;
            _isThresholdDirty = false;
          }

          if (shouldAcceptManualRelay) {
            _draftManualRelay = reading.manualRelay;
            _isManualRelayDirty = false;
          }

          if (shouldAcceptMode) {
            _draftMode = reading.relayMode;
            _isModeDirty = false;
          }

          _lastError = null;
        });

        _maybeShowAlert(reading);
      } catch (error) {
        if (!mounted) {
          return;
        }

        setState(() {
          _lastError = 'JSON parse error: $error';
        });
      }
    }
  }

  Future<void> _maybeShowAlert(WaterReading reading) async {
    final isAlert = reading.status == 'LOW' || reading.status == 'HIGH';

    if (!isAlert) {
      _lastNotifiedStatus = null;
      return;
    }

    if (_lastNotifiedStatus == reading.status) {
      return;
    }

    _lastNotifiedStatus = reading.status;
    await NotificationService.instance.showThresholdAlert(reading);
  }

  Future<void> _publishRelayControl({
    RelayControlMode? mode,
    int? threshold,
    bool? relay,
  }) async {
    if (_connectionStatus != BrokerConnectionStatus.connected) {
      setState(() {
        _lastError = 'Brokerga ulanmaguncha relay boshqaruvi ishlamaydi.';
      });
      return;
    }

    final nextMode = mode ?? _draftMode;
    final nextThreshold = threshold ?? _draftThreshold;
    final nextRelay = relay ?? _draftManualRelay;
    final appliedMode = _reading?.relayMode ?? _draftMode;
    final appliedThreshold = _reading?.threshold ?? _draftThreshold;
    final appliedManualRelay = _reading?.manualRelay ?? _draftManualRelay;

    final builder = MqttClientPayloadBuilder()
      ..addString(
        jsonEncode({
          'mode': nextMode.mqttValue,
          'threshold': nextThreshold,
          'relay': nextRelay,
        }),
      );

    try {
      _client.publishMessage(
        _controlTopic,
        MqttQos.atLeastOnce,
        builder.payload!,
        retain: true,
      );
    } catch (error) {
      if (!mounted) {
        return;
      }

      setState(() {
        _lastError = 'Relay control publish failed: $error';
      });
      return;
    }

    if (!mounted) {
      return;
    }

    setState(() {
      _draftMode = nextMode;
      _draftThreshold = nextThreshold;
      _draftManualRelay = nextRelay;
      _isModeDirty = _isModeDirty || nextMode != appliedMode;
      _isThresholdDirty =
          _isThresholdDirty || nextThreshold != appliedThreshold;
      _isManualRelayDirty =
          _isManualRelayDirty || nextRelay != appliedManualRelay;
      _isPublishingControl = true;
      _lastError = null;
    });

    await Future<void>.delayed(const Duration(milliseconds: 400));
    if (!mounted) {
      return;
    }

    setState(() {
      _isPublishingControl = false;
    });
  }

  @override
  void dispose() {
    _isDisposing = true;
    _reconnectTimer?.cancel();
    _updatesSub?.cancel();
    _client.onDisconnected = null;
    _client.disconnect();
    super.dispose();
  }

  @override
  Widget build(BuildContext context) {
    final theme = Theme.of(context);
    final reading = _reading;
    final percent = reading?.percent ?? 0;
    final status = reading?.status ?? 'WAITING';
    final relayText = reading?.relay == true ? 'ON' : 'OFF';
    final updatedAt = reading?.receivedAt != null
        ? _formatTime(reading!.receivedAt)
        : '--:--:--';

    return Scaffold(
      appBar: AppBar(title: const Text('Automatic Water Level Monitoring')),
      body: SafeArea(
        child: ListView(
          padding: const EdgeInsets.all(20),
          children: [
            _buildHeroCard(theme, percent, status),
            const SizedBox(height: 16),
            Wrap(
              spacing: 12,
              runSpacing: 12,
              children: [
                _InfoTile(
                  icon: Icons.link_rounded,
                  label: 'MQTT Connection',
                  value: _connectionStatus.label,
                  accentColor: _connectionStatus.color,
                ),
                _InfoTile(
                  icon: Icons.power_settings_new_rounded,
                  label: 'Relay State',
                  value: relayText,
                  accentColor: reading?.relay == true
                      ? theme.colorScheme.error
                      : theme.colorScheme.primary,
                ),
                _InfoTile(
                  icon: Icons.schedule_rounded,
                  label: 'Last Updated',
                  value: updatedAt,
                  accentColor: theme.colorScheme.secondary,
                ),
                _InfoTile(
                  icon: Icons.waves_rounded,
                  label: 'Sensor Level',
                  value: '${reading?.level ?? 0}%',
                  accentColor: theme.colorScheme.tertiary,
                ),
              ],
            ),
            const SizedBox(height: 16),
            _buildRelayControlCard(
              theme,
              _draftMode,
              _draftThreshold,
              _draftManualRelay,
            ),
            const SizedBox(height: 16),
            Card(
              child: Padding(
                padding: const EdgeInsets.all(20),
                child: Column(
                  crossAxisAlignment: CrossAxisAlignment.start,
                  children: [
                    Text('Broker Details', style: theme.textTheme.titleMedium),
                    const SizedBox(height: 12),
                    _DetailRow(
                      label: 'Broker',
                      value: brokerDisplayLabel(_broker, _port),
                    ),
                    const SizedBox(height: 8),
                    _DetailRow(label: 'Telemetry', value: _telemetryTopic),
                    const SizedBox(height: 8),
                    _DetailRow(label: 'Control', value: _controlTopic),
                    const SizedBox(height: 8),
                    _DetailRow(
                      label: 'Alert Mode',
                      value: 'LOW / HIGH threshold notifications',
                    ),
                    if (_lastError != null) ...[
                      const SizedBox(height: 16),
                      Container(
                        width: double.infinity,
                        padding: const EdgeInsets.all(14),
                        decoration: BoxDecoration(
                          color: theme.colorScheme.errorContainer,
                          borderRadius: BorderRadius.circular(18),
                        ),
                        child: Text(
                          _lastError!,
                          style: theme.textTheme.bodyMedium?.copyWith(
                            color: theme.colorScheme.onErrorContainer,
                          ),
                        ),
                      ),
                    ],
                  ],
                ),
              ),
            ),
          ],
        ),
      ),
    );
  }

  Widget _buildHeroCard(ThemeData theme, int percent, String status) {
    final statusColor = _statusColor(theme.colorScheme, status);

    return Card(
      child: Padding(
        padding: const EdgeInsets.all(24),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.start,
          children: [
            Text('Current Water Level', style: theme.textTheme.titleLarge),
            const SizedBox(height: 8),
            Text(
              'Real-time level from MQTT topic $_telemetryTopic',
              style: theme.textTheme.bodyMedium?.copyWith(
                color: theme.colorScheme.onSurfaceVariant,
              ),
            ),
            const SizedBox(height: 24),
            Center(
              child: TweenAnimationBuilder<double>(
                tween: Tween<double>(end: percent.toDouble()),
                duration: const Duration(milliseconds: 700),
                curve: Curves.easeOutCubic,
                builder: (context, animatedValue, _) {
                  final value = (animatedValue / 100).clamp(0.0, 1.0);

                  return SizedBox(
                    width: 240,
                    height: 240,
                    child: Stack(
                      alignment: Alignment.center,
                      children: [
                        SizedBox(
                          width: 220,
                          height: 220,
                          child: CircularProgressIndicator(
                            value: value,
                            strokeWidth: 16,
                            backgroundColor:
                                theme.colorScheme.surfaceContainerHighest,
                            valueColor: AlwaysStoppedAnimation<Color>(
                              statusColor,
                            ),
                          ),
                        ),
                        Column(
                          mainAxisSize: MainAxisSize.min,
                          children: [
                            Text(
                              '${animatedValue.round()}%',
                              style: theme.textTheme.displaySmall?.copyWith(
                                fontWeight: FontWeight.w700,
                              ),
                            ),
                            const SizedBox(height: 8),
                            _StatusBadge(status: status, color: statusColor),
                          ],
                        ),
                      ],
                    ),
                  );
                },
              ),
            ),
          ],
        ),
      ),
    );
  }

  Widget _buildRelayControlCard(
    ThemeData theme,
    RelayControlMode relayMode,
    int threshold,
    bool manualRelay,
  ) {
    final canControl = _connectionStatus == BrokerConnectionStatus.connected;

    return Card(
      child: Padding(
        padding: const EdgeInsets.all(20),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.start,
          children: [
            Row(
              children: [
                Expanded(
                  child: Text(
                    'Relay Control',
                    style: theme.textTheme.titleMedium,
                  ),
                ),
                if (_isPublishingControl)
                  SizedBox(
                    width: 18,
                    height: 18,
                    child: CircularProgressIndicator(
                      strokeWidth: 2,
                      color: theme.colorScheme.primary,
                    ),
                  ),
              ],
            ),
            const SizedBox(height: 8),
            Text(
              'AUTO mode relayni tanlangan foizdan past yoki teng bo‘lganda yoqadi. MANUAL mode relayni qo‘lda boshqaradi.',
              style: theme.textTheme.bodyMedium?.copyWith(
                color: theme.colorScheme.onSurfaceVariant,
              ),
            ),
            const SizedBox(height: 20),
            SegmentedButton<RelayControlMode>(
              segments: const [
                ButtonSegment(
                  value: RelayControlMode.auto,
                  label: Text('AUTO'),
                  icon: Icon(Icons.tune_rounded),
                ),
                ButtonSegment(
                  value: RelayControlMode.manual,
                  label: Text('MANUAL'),
                  icon: Icon(Icons.touch_app_rounded),
                ),
              ],
              selected: {relayMode},
              onSelectionChanged: canControl
                  ? (selection) {
                      final selectedMode = selection.first;
                      unawaited(
                        _publishRelayControl(
                          mode: selectedMode,
                          threshold: threshold,
                          relay: manualRelay,
                        ),
                      );
                    }
                  : null,
            ),
            const SizedBox(height: 20),
            Container(
              padding: const EdgeInsets.all(16),
              decoration: BoxDecoration(
                color: theme.colorScheme.surfaceContainerHighest.withValues(
                  alpha: 0.55,
                ),
                borderRadius: BorderRadius.circular(20),
              ),
              child: Column(
                crossAxisAlignment: CrossAxisAlignment.start,
                children: [
                  Text(
                    'Auto threshold: $_draftThreshold%',
                    style: theme.textTheme.titleSmall?.copyWith(
                      fontWeight: FontWeight.w700,
                    ),
                  ),
                  const SizedBox(height: 6),
                  Text(
                    'Sath $_draftThreshold% yoki undan past bo‘lsa relay ON bo‘ladi.',
                    style: theme.textTheme.bodyMedium?.copyWith(
                      color: theme.colorScheme.onSurfaceVariant,
                    ),
                  ),
                  Slider(
                    value: _draftThreshold.toDouble(),
                    min: 0,
                    max: 100,
                    divisions: 100,
                    label: '$_draftThreshold%',
                    onChanged:
                        (relayMode == RelayControlMode.auto && canControl)
                        ? (value) {
                            final nextThreshold = value.round();
                            setState(() {
                              _draftThreshold = nextThreshold;
                              _isThresholdDirty =
                                  nextThreshold !=
                                  (_reading?.threshold ??
                                      _defaultRelayThreshold);
                            });
                          }
                        : null,
                  ),
                  Align(
                    alignment: Alignment.centerRight,
                    child: FilledButton.icon(
                      onPressed:
                          (relayMode == RelayControlMode.auto &&
                              canControl &&
                              _isThresholdDirty)
                          ? () {
                              unawaited(
                                _publishRelayControl(
                                  mode: RelayControlMode.auto,
                                  threshold: _draftThreshold,
                                  relay: manualRelay,
                                ),
                              );
                            }
                          : null,
                      icon: const Icon(Icons.upload_rounded),
                      label: const Text('Apply Threshold'),
                    ),
                  ),
                ],
              ),
            ),
            const SizedBox(height: 16),
            SwitchListTile.adaptive(
              contentPadding: EdgeInsets.zero,
              title: const Text('Manual relay'),
              subtitle: Text(
                relayMode == RelayControlMode.manual
                    ? 'Relayni hozir qo‘lda boshqaryapsiz.'
                    : 'Manual boshqaruv uchun MANUAL mode ni tanlang.',
              ),
              value: manualRelay,
              onChanged: (relayMode == RelayControlMode.manual && canControl)
                  ? (value) {
                      unawaited(
                        _publishRelayControl(
                          mode: RelayControlMode.manual,
                          threshold: threshold,
                          relay: value,
                        ),
                      );
                    }
                  : null,
            ),
          ],
        ),
      ),
    );
  }

  Color _statusColor(ColorScheme scheme, String status) {
    switch (status) {
      case 'LOW':
        return scheme.error;
      case 'MEDIUM':
        return const Color(0xFF3BAF75);
      case 'HIGH':
        return const Color(0xFFF39A3E);
      default:
        return scheme.primary;
    }
  }

  String _formatTime(DateTime dateTime) {
    final hh = dateTime.hour.toString().padLeft(2, '0');
    final mm = dateTime.minute.toString().padLeft(2, '0');
    final ss = dateTime.second.toString().padLeft(2, '0');
    return '$hh:$mm:$ss';
  }
}

enum BrokerConnectionStatus {
  connecting,
  connected,
  disconnected;

  String get label {
    switch (this) {
      case BrokerConnectionStatus.connecting:
        return 'CONNECTING';
      case BrokerConnectionStatus.connected:
        return 'CONNECTED';
      case BrokerConnectionStatus.disconnected:
        return 'DISCONNECTED';
    }
  }

  Color get color {
    switch (this) {
      case BrokerConnectionStatus.connecting:
        return const Color(0xFFF0B23F);
      case BrokerConnectionStatus.connected:
        return const Color(0xFF3BAF75);
      case BrokerConnectionStatus.disconnected:
        return const Color(0xFFD95555);
    }
  }
}

class WaterReading {
  const WaterReading({
    required this.level,
    required this.percent,
    required this.status,
    required this.relay,
    required this.relayMode,
    required this.threshold,
    required this.manualRelay,
    required this.receivedAt,
  });

  final int level;
  final int percent;
  final String status;
  final bool relay;
  final RelayControlMode relayMode;
  final int threshold;
  final bool manualRelay;
  final DateTime receivedAt;

  factory WaterReading.fromJson(Map<String, dynamic> json) {
    final percent = _toInt(json['percent'] ?? json['level']);

    return WaterReading(
      level: _toInt(json['level'] ?? percent),
      percent: percent,
      status: (json['status'] ?? 'UNKNOWN').toString().toUpperCase(),
      relay: _toBool(json['relay']),
      relayMode: RelayControlMode.fromJson(json['mode']),
      threshold: _toInt(json['threshold'] ?? _defaultRelayThreshold),
      manualRelay: _toBool(json['manualRelay']),
      receivedAt: DateTime.now(),
    );
  }

  static int _toInt(Object? value) {
    if (value is int) {
      return value;
    }
    if (value is double) {
      return value.round();
    }
    return int.tryParse(value?.toString() ?? '') ?? 0;
  }

  static bool _toBool(Object? value) {
    if (value is bool) {
      return value;
    }

    final normalized = value?.toString().toLowerCase();
    return normalized == 'true' || normalized == '1';
  }
}

enum RelayControlMode {
  auto,
  manual;

  String get mqttValue {
    switch (this) {
      case RelayControlMode.auto:
        return 'AUTO';
      case RelayControlMode.manual:
        return 'MANUAL';
    }
  }

  static RelayControlMode fromJson(Object? value) {
    final normalized = value?.toString().toUpperCase();
    if (normalized == 'MANUAL') {
      return RelayControlMode.manual;
    }

    return RelayControlMode.auto;
  }
}

class NotificationService {
  NotificationService._();

  static final NotificationService instance = NotificationService._();

  Future<void> initialize() async {
    // Request notification permissions during startup so threshold alerts work
    // immediately on Android devices.
    const settings = InitializationSettings(
      android: AndroidInitializationSettings('@mipmap/ic_launcher'),
      iOS: DarwinInitializationSettings(),
      macOS: DarwinInitializationSettings(),
    );

    await _notificationsPlugin.initialize(settings);

    final androidImplementation = _notificationsPlugin
        .resolvePlatformSpecificImplementation<
          AndroidFlutterLocalNotificationsPlugin
        >();
    await androidImplementation?.createNotificationChannel(_alertChannel);
    await androidImplementation?.requestNotificationsPermission();

    final iosImplementation = _notificationsPlugin
        .resolvePlatformSpecificImplementation<
          IOSFlutterLocalNotificationsPlugin
        >();
    await iosImplementation?.requestPermissions(
      alert: true,
      badge: true,
      sound: true,
    );

    final macosImplementation = _notificationsPlugin
        .resolvePlatformSpecificImplementation<
          MacOSFlutterLocalNotificationsPlugin
        >();
    await macosImplementation?.requestPermissions(
      alert: true,
      badge: true,
      sound: true,
    );
  }

  Future<void> showThresholdAlert(WaterReading reading) async {
    final details = NotificationDetails(
      android: AndroidNotificationDetails(
        _alertChannel.id,
        _alertChannel.name,
        channelDescription: _alertChannel.description,
        importance: Importance.max,
        priority: Priority.high,
        playSound: true,
        enableVibration: true,
      ),
      iOS: const DarwinNotificationDetails(),
      macOS: const DarwinNotificationDetails(),
    );

    await _notificationsPlugin.show(
      DateTime.now().millisecondsSinceEpoch.remainder(100000),
      'Suv sathi ogohlantirish',
      'Sath: ${reading.percent}% | Holat: ${reading.status}',
      details,
    );
  }
}

class _StatusBadge extends StatelessWidget {
  const _StatusBadge({required this.status, required this.color});

  final String status;
  final Color color;

  @override
  Widget build(BuildContext context) {
    return Container(
      padding: const EdgeInsets.symmetric(horizontal: 14, vertical: 8),
      decoration: BoxDecoration(
        color: color.withValues(alpha: 0.16),
        borderRadius: BorderRadius.circular(999),
      ),
      child: Text(
        status,
        style: Theme.of(context).textTheme.labelLarge?.copyWith(
          color: color,
          fontWeight: FontWeight.w700,
        ),
      ),
    );
  }
}

class _InfoTile extends StatelessWidget {
  const _InfoTile({
    required this.icon,
    required this.label,
    required this.value,
    required this.accentColor,
  });

  final IconData icon;
  final String label;
  final String value;
  final Color accentColor;

  @override
  Widget build(BuildContext context) {
    final theme = Theme.of(context);
    final width = (MediaQuery.of(context).size.width - 52) / 2;

    return SizedBox(
      width: width > 320 ? 320 : width,
      child: Card(
        child: Padding(
          padding: const EdgeInsets.all(18),
          child: Row(
            children: [
              Container(
                width: 48,
                height: 48,
                decoration: BoxDecoration(
                  color: accentColor.withValues(alpha: 0.16),
                  borderRadius: BorderRadius.circular(16),
                ),
                child: Icon(icon, color: accentColor),
              ),
              const SizedBox(width: 14),
              Expanded(
                child: Column(
                  crossAxisAlignment: CrossAxisAlignment.start,
                  mainAxisSize: MainAxisSize.min,
                  children: [
                    Text(
                      label,
                      style: theme.textTheme.bodyMedium?.copyWith(
                        color: theme.colorScheme.onSurfaceVariant,
                      ),
                    ),
                    const SizedBox(height: 4),
                    Text(
                      value,
                      style: theme.textTheme.titleMedium?.copyWith(
                        fontWeight: FontWeight.w700,
                      ),
                    ),
                  ],
                ),
              ),
            ],
          ),
        ),
      ),
    );
  }
}

class _DetailRow extends StatelessWidget {
  const _DetailRow({required this.label, required this.value});

  final String label;
  final String value;

  @override
  Widget build(BuildContext context) {
    final theme = Theme.of(context);

    return Row(
      children: [
        Expanded(
          child: Text(
            label,
            style: theme.textTheme.bodyMedium?.copyWith(
              color: theme.colorScheme.onSurfaceVariant,
            ),
          ),
        ),
        const SizedBox(width: 12),
        Flexible(
          child: Text(
            value,
            textAlign: TextAlign.right,
            style: theme.textTheme.bodyLarge?.copyWith(
              fontWeight: FontWeight.w600,
            ),
          ),
        ),
      ],
    );
  }
}
