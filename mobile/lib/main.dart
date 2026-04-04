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
  'Suv Sath Ogohlantirishlari',
  description: 'Suv sathi past yoki yuqori bo‘lganda ogohlantirish beradi',
  importance: Importance.max,
);

String _statusLabel(String status) {
  switch (status) {
    case 'LOW':
      return 'PAST';
    case 'MEDIUM':
      return 'ME’YOR';
    case 'HIGH':
      return 'YUQORI';
    case 'WAITING':
      return 'KUTILMOQDA';
    case 'UNKNOWN':
      return 'NOMA’LUM';
    default:
      return status;
  }
}

String _relayStateLabel(bool isOn) => isOn ? 'YOQIQ' : 'O‘CHIQ';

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
      title: 'Avtomatik Suv Sathi Nazorati',
      debugShowCheckedModeBanner: false,
      themeMode: ThemeMode.system,
      theme: _buildTheme(Brightness.light),
      darkTheme: _buildTheme(Brightness.dark),
      home: WaterLevelDashboard(autoConnect: autoConnect),
    );
  }

  ThemeData _buildTheme(Brightness brightness) {
    final isDark = brightness == Brightness.dark;
    final scheme = ColorScheme.fromSeed(
      seedColor: const Color(0xFF127C7E),
      brightness: brightness,
    );

    final base = ThemeData(useMaterial3: true, colorScheme: scheme);

    return base.copyWith(
      scaffoldBackgroundColor: Colors.transparent,
      appBarTheme: AppBarTheme(
        backgroundColor: Colors.transparent,
        foregroundColor: scheme.onSurface,
        elevation: 0,
        centerTitle: false,
        scrolledUnderElevation: 0,
        titleTextStyle: base.textTheme.titleLarge?.copyWith(
          fontWeight: FontWeight.w800,
          letterSpacing: -0.4,
        ),
      ),
      cardTheme: CardThemeData(
        elevation: 0,
        color: isDark ? const Color(0xCC0F2328) : const Color(0xF7FFFFFF),
        surfaceTintColor: Colors.transparent,
        shape: RoundedRectangleBorder(borderRadius: BorderRadius.circular(28)),
      ),
      filledButtonTheme: FilledButtonThemeData(
        style: FilledButton.styleFrom(
          minimumSize: const Size(0, 48),
          padding: const EdgeInsets.symmetric(horizontal: 18, vertical: 14),
          shape: RoundedRectangleBorder(
            borderRadius: BorderRadius.circular(18),
          ),
        ),
      ),
      outlinedButtonTheme: OutlinedButtonThemeData(
        style: OutlinedButton.styleFrom(
          minimumSize: const Size(0, 48),
          padding: const EdgeInsets.symmetric(horizontal: 18, vertical: 14),
          side: BorderSide(color: scheme.outlineVariant),
          shape: RoundedRectangleBorder(
            borderRadius: BorderRadius.circular(18),
          ),
        ),
      ),
      segmentedButtonTheme: SegmentedButtonThemeData(
        style: ButtonStyle(
          padding: WidgetStatePropertyAll(
            const EdgeInsets.symmetric(horizontal: 16, vertical: 14),
          ),
          side: WidgetStateProperty.resolveWith(
            (states) => BorderSide(
              color: states.contains(WidgetState.selected)
                  ? scheme.primary
                  : scheme.outlineVariant,
            ),
          ),
          shape: WidgetStatePropertyAll(
            RoundedRectangleBorder(borderRadius: BorderRadius.circular(18)),
          ),
        ),
      ),
      sliderTheme: base.sliderTheme.copyWith(
        trackHeight: 6,
        thumbShape: const RoundSliderThumbShape(enabledThumbRadius: 9),
        overlayShape: const RoundSliderOverlayShape(overlayRadius: 20),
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
        _lastError = 'MQTT ulanishi muvaffaqiyatsiz: $error';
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
            'Broker holati qaytdi: '
            '${_client.connectionStatus?.state.name ?? 'noma’lum'}';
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
          throw const FormatException('JSON ma’lumot formati noto‘g‘ri');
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
          _lastError = 'JSON tahlil xatosi: $error';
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
        _lastError = 'Rele boshqaruv buyrug‘ini yuborib bo‘lmadi: $error';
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

  bool get _hasDraftChanges =>
      _isThresholdDirty || _isManualRelayDirty || _isModeDirty;

  void _resetDraftsToApplied() {
    setState(() {
      _draftThreshold = _reading?.threshold ?? _defaultRelayThreshold;
      _draftManualRelay = _reading?.manualRelay ?? false;
      _draftMode = _reading?.relayMode ?? RelayControlMode.auto;
      _isThresholdDirty = false;
      _isManualRelayDirty = false;
      _isModeDirty = false;
      _lastError = null;
    });
  }

  Future<void> _retryConnection() async {
    if (_client.connectionStatus?.state == MqttConnectionState.connected) {
      _client.disconnect();
      await Future<void>.delayed(const Duration(milliseconds: 250));
    }

    await _connect();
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
    final relayText = _relayStateLabel(reading?.relay == true);
    final updatedAt = reading?.receivedAt != null
        ? _formatTime(reading!.receivedAt)
        : '--:--:--';
    final size = MediaQuery.of(context).size;

    return Scaffold(
      extendBodyBehindAppBar: true,
      appBar: AppBar(
        titleSpacing: 20,
        title: Column(
          crossAxisAlignment: CrossAxisAlignment.start,
          children: [
            const Text('Avtomatik Suv Sathi Nazorati'),
            Text(
              'Suv baki holati va rele boshqaruvi uchun MVP panel',
              style: theme.textTheme.bodySmall?.copyWith(
                color: theme.colorScheme.onSurfaceVariant,
              ),
            ),
          ],
        ),
        actions: [
          Padding(
            padding: const EdgeInsets.only(right: 12),
            child: IconButton.filledTonal(
              tooltip: 'Brokerga qayta ulash',
              onPressed: _isConnecting
                  ? null
                  : () => unawaited(_retryConnection()),
              icon: _isConnecting
                  ? SizedBox(
                      width: 18,
                      height: 18,
                      child: CircularProgressIndicator(
                        strokeWidth: 2,
                        color: theme.colorScheme.primary,
                      ),
                    )
                  : Icon(
                      _connectionStatus == BrokerConnectionStatus.connected
                          ? Icons.sync_rounded
                          : Icons.wifi_find_rounded,
                    ),
            ),
          ),
        ],
      ),
      body: Container(
        decoration: BoxDecoration(
          gradient: LinearGradient(
            begin: Alignment.topCenter,
            end: Alignment.bottomCenter,
            colors: [
              theme.brightness == Brightness.dark
                  ? const Color(0xFF051117)
                  : const Color(0xFFE6F7F6),
              theme.brightness == Brightness.dark
                  ? const Color(0xFF081E23)
                  : const Color(0xFFF8FCFC),
            ],
          ),
        ),
        child: Stack(
          children: [
            _BackdropGlow(
              alignment: Alignment.topRight,
              offset: Offset(size.width * 0.22, -size.width * 0.14),
              size: size.width * 0.55,
              color: theme.colorScheme.primary.withValues(alpha: 0.14),
            ),
            _BackdropGlow(
              alignment: Alignment.centerLeft,
              offset: Offset(-size.width * 0.2, size.height * 0.08),
              size: size.width * 0.4,
              color: theme.colorScheme.tertiary.withValues(alpha: 0.12),
            ),
            SafeArea(
              child: ListView(
                padding: const EdgeInsets.fromLTRB(20, 8, 20, 24),
                children: [
                  _buildHeroCard(theme, reading, percent, status, relayText),
                  const SizedBox(height: 16),
                  _buildSystemSummaryCard(theme, reading, updatedAt),
                  const SizedBox(height: 16),
                  Wrap(
                    spacing: 12,
                    runSpacing: 12,
                    children: [
                      _InfoTile(
                        icon: Icons.link_rounded,
                        label: 'MQTT Ulanish',
                        value: _connectionStatus.label,
                        accentColor: _connectionStatus.color,
                      ),
                      _InfoTile(
                        icon: Icons.power_settings_new_rounded,
                        label: 'Rele Holati',
                        value: relayText,
                        accentColor: reading?.relay == true
                            ? theme.colorScheme.error
                            : theme.colorScheme.primary,
                      ),
                      _InfoTile(
                        icon: Icons.schedule_rounded,
                        label: 'Oxirgi Yangilanish',
                        value: updatedAt,
                        accentColor: theme.colorScheme.secondary,
                      ),
                      _InfoTile(
                        icon: Icons.waves_rounded,
                        label: 'Sensor Sath',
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
                  _buildBrokerDetailsCard(theme),
                ],
              ),
            ),
          ],
        ),
      ),
    );
  }

  Widget _buildHeroCard(
    ThemeData theme,
    WaterReading? reading,
    int percent,
    String status,
    String relayText,
  ) {
    final statusColor = _statusColor(theme.colorScheme, status);
    final heroTitle = switch (status) {
      'LOW' => 'Suv sathi xavfsiz oraliqdan past',
      'HIGH' => 'Suv sathi xavfsiz oraliqdan yuqori',
      'MEDIUM' => 'Suv sathi me’yorda va barqaror',
      _ => 'Birinchi telemetriya kutilmoqda',
    };
    final heroSubtitle = switch (_connectionStatus) {
      BrokerConnectionStatus.connected when reading != null =>
        '$_telemetryTopic topicidan jonli ma’lumot olinmoqda. Rele boshqaruvi shu paneldan ishlaydi.',
      BrokerConnectionStatus.connected =>
        'Broker ulangan. Panel tayyor va keyingi ESP32 yangilanishini kutmoqda.',
      BrokerConnectionStatus.connecting =>
        'MQTT brokerga ulanmoqda va jonli panel tayyorlanmoqda.',
      BrokerConnectionStatus.disconnected =>
        'Hozir aloqa uzilgan. Ilova avtomatik qayta urinadi.',
    };

    return Card(
      clipBehavior: Clip.antiAlias,
      child: Container(
        decoration: BoxDecoration(
          gradient: LinearGradient(
            begin: Alignment.topLeft,
            end: Alignment.bottomRight,
            colors: [
              statusColor.withValues(alpha: 0.22),
              theme.cardTheme.color ?? theme.colorScheme.surface,
            ],
          ),
        ),
        padding: const EdgeInsets.all(24),
        child: LayoutBuilder(
          builder: (context, constraints) {
            final isCompact = constraints.maxWidth < 680;

            final headline = Column(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                Wrap(
                  spacing: 10,
                  runSpacing: 10,
                  children: [
                    _StatusBadge(
                      status: _statusLabel(status),
                      color: statusColor,
                    ),
                    _FactChip(
                      label: 'Rele',
                      value: relayText,
                      color: theme.colorScheme.primary,
                    ),
                    _FactChip(
                      label: 'Rejim',
                      value: _draftMode.displayLabel,
                      color: theme.colorScheme.secondary,
                    ),
                    _FactChip(
                      label: 'Chegara',
                      value: '$_draftThreshold%',
                      color: theme.colorScheme.tertiary,
                    ),
                  ],
                ),
                const SizedBox(height: 18),
                Text(
                  heroTitle,
                  style: theme.textTheme.headlineSmall?.copyWith(
                    fontWeight: FontWeight.w800,
                    letterSpacing: -0.6,
                  ),
                ),
                const SizedBox(height: 10),
                Text(
                  heroSubtitle,
                  style: theme.textTheme.bodyLarge?.copyWith(
                    height: 1.5,
                    color: theme.colorScheme.onSurfaceVariant,
                  ),
                ),
              ],
            );

            final gauge = Center(
              child: TweenAnimationBuilder<double>(
                tween: Tween<double>(end: percent.toDouble()),
                duration: const Duration(milliseconds: 700),
                curve: Curves.easeOutCubic,
                builder: (context, animatedValue, _) {
                  final value = (animatedValue / 100).clamp(0.0, 1.0);

                  return Container(
                    width: 248,
                    height: 248,
                    decoration: BoxDecoration(
                      shape: BoxShape.circle,
                      color: theme.colorScheme.surface.withValues(alpha: 0.74),
                      boxShadow: [
                        BoxShadow(
                          color: statusColor.withValues(alpha: 0.18),
                          blurRadius: 34,
                          spreadRadius: 4,
                        ),
                      ],
                    ),
                    child: Stack(
                      alignment: Alignment.center,
                      children: [
                        SizedBox(
                          width: 214,
                          height: 214,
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
                                fontWeight: FontWeight.w800,
                              ),
                            ),
                            const SizedBox(height: 6),
                            Text(
                              'Joriy sath',
                              style: theme.textTheme.bodyMedium?.copyWith(
                                color: theme.colorScheme.onSurfaceVariant,
                              ),
                            ),
                          ],
                        ),
                      ],
                    ),
                  );
                },
              ),
            );

            if (isCompact) {
              return Column(
                crossAxisAlignment: CrossAxisAlignment.start,
                children: [headline, const SizedBox(height: 24), gauge],
              );
            }

            return Row(
              children: [
                Expanded(child: headline),
                const SizedBox(width: 24),
                gauge,
              ],
            );
          },
        ),
      ),
    );
  }

  Widget _buildSystemSummaryCard(
    ThemeData theme,
    WaterReading? reading,
    String updatedAt,
  ) {
    final insight = _buildInsight(theme, reading);

    return Card(
      child: Padding(
        padding: const EdgeInsets.all(20),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.start,
          children: [
            Row(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                Container(
                  width: 52,
                  height: 52,
                  decoration: BoxDecoration(
                    color: insight.color.withValues(alpha: 0.16),
                    borderRadius: BorderRadius.circular(18),
                  ),
                  child: Icon(insight.icon, color: insight.color),
                ),
                const SizedBox(width: 14),
                Expanded(
                  child: Column(
                    crossAxisAlignment: CrossAxisAlignment.start,
                    children: [
                      Text(
                        insight.title,
                        style: theme.textTheme.titleLarge?.copyWith(
                          fontWeight: FontWeight.w800,
                        ),
                      ),
                      const SizedBox(height: 6),
                      Text(
                        insight.message,
                        style: theme.textTheme.bodyMedium?.copyWith(
                          height: 1.5,
                          color: theme.colorScheme.onSurfaceVariant,
                        ),
                      ),
                    ],
                  ),
                ),
              ],
            ),
            const SizedBox(height: 18),
            Wrap(
              spacing: 10,
              runSpacing: 10,
              children: [
                _FactChip(
                  label: 'Yangilandi',
                  value: updatedAt,
                  color: theme.colorScheme.secondary,
                ),
                _FactChip(
                  label: 'Boshqaruv rejimi',
                  value: _draftMode.displayLabel,
                  color: theme.colorScheme.primary,
                ),
                _FactChip(
                  label: 'Qoralama chegara',
                  value: '$_draftThreshold%',
                  color: theme.colorScheme.tertiary,
                ),
                _FactChip(
                  label: 'Qoralama rele',
                  value: _relayStateLabel(_draftManualRelay),
                  color: theme.colorScheme.error,
                ),
              ],
            ),
            if (_connectionStatus != BrokerConnectionStatus.connected ||
                _hasDraftChanges ||
                _lastError != null) ...[
              const SizedBox(height: 18),
              Wrap(
                spacing: 12,
                runSpacing: 12,
                children: [
                  if (_connectionStatus != BrokerConnectionStatus.connected)
                    OutlinedButton.icon(
                      onPressed: _isConnecting
                          ? null
                          : () => unawaited(_retryConnection()),
                      icon: const Icon(Icons.sync_rounded),
                      label: const Text('Hozir Qayta Ulanish'),
                    ),
                  if (_hasDraftChanges)
                    OutlinedButton.icon(
                      onPressed: _resetDraftsToApplied,
                      icon: const Icon(Icons.undo_rounded),
                      label: const Text('Qoralamani Tiklash'),
                    ),
                ],
              ),
            ],
          ],
        ),
      ),
    );
  }

  _SystemInsight _buildInsight(ThemeData theme, WaterReading? reading) {
    if (_connectionStatus == BrokerConnectionStatus.disconnected) {
      return _SystemInsight(
        title: 'Broker bilan aloqa uzildi',
        message:
            'Panel hozir yangi sensor ma’lumotini qabul qila olmayapti. Qayta ulanishni bosing yoki broker va qurilma online ekanini tekshiring.',
        icon: Icons.portable_wifi_off_rounded,
        color: theme.colorScheme.error,
      );
    }

    if (_connectionStatus == BrokerConnectionStatus.connecting) {
      return _SystemInsight(
        title: 'Jonli brokerga ulanmoqda',
        message:
            'Ilova MQTT sessiyani ochmoqda va broker javob berishi bilan telemetriyaga ulanadi.',
        icon: Icons.sync_rounded,
        color: const Color(0xFFF0B23F),
      );
    }

    if (reading == null) {
      return _SystemInsight(
        title: 'Birinchi telemetriya kutilmoqda',
        message:
            'Broker ulanishi sog‘lom. ESP32 $_telemetryTopic topiciga keyingi xabarni yuborgach panel to‘ldiriladi.',
        icon: Icons.hourglass_top_rounded,
        color: theme.colorScheme.primary,
      );
    }

    switch (reading.status) {
      case 'LOW':
        return _SystemInsight(
          title: 'Past suv sathi ogohlantirishi faol',
          message:
              'Suv sathi belgilangan ishchi oraliqdan past. Bak bo‘shab qolishidan oldin kirish oqimi yoki to‘ldirish logikasini tekshiring.',
          icon: Icons.warning_amber_rounded,
          color: theme.colorScheme.error,
        );
      case 'HIGH':
        return _SystemInsight(
          title: 'Yuqori suv sathi ogohlantirishi faol',
          message:
              'Bakdagi suv sathi yuqori va rele himoyasi yoqilgan. Toshib ketish holatini yoki nasos to‘xtash logikasini tekshiring.',
          icon: Icons.water_damage_rounded,
          color: const Color(0xFFF39A3E),
        );
      default:
        return _SystemInsight(
          title: 'Tizim normal ishlayapti',
          message:
              'Suv sathi belgilangan oraliqda va panel qurilmadan yangi telemetriya olayapti.',
          icon: Icons.verified_rounded,
          color: const Color(0xFF3BAF75),
        );
    }
  }

  Widget _buildRelayControlCard(
    ThemeData theme,
    RelayControlMode relayMode,
    int threshold,
    bool manualRelay,
  ) {
    final canControl = _connectionStatus == BrokerConnectionStatus.connected;
    final appliedThreshold = _reading?.threshold ?? _defaultRelayThreshold;
    final appliedMode = _reading?.relayMode ?? RelayControlMode.auto;
    final appliedManualRelay = _reading?.manualRelay ?? false;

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
                    'Rele Boshqaruvi',
                    style: theme.textTheme.titleMedium?.copyWith(
                      fontWeight: FontWeight.w800,
                    ),
                  ),
                ),
                if (_hasDraftChanges)
                  Container(
                    padding: const EdgeInsets.symmetric(
                      horizontal: 10,
                      vertical: 6,
                    ),
                    decoration: BoxDecoration(
                      color: theme.colorScheme.secondaryContainer,
                      borderRadius: BorderRadius.circular(999),
                    ),
                    child: Text(
                      'Qoralama o‘zgarishlar',
                      style: theme.textTheme.labelLarge?.copyWith(
                        color: theme.colorScheme.onSecondaryContainer,
                        fontWeight: FontWeight.w700,
                      ),
                    ),
                  ),
                if (_hasDraftChanges) const SizedBox(width: 10),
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
              'AVTO rejimda suv sathi tanlangan chegaraga teng yoki undan past bo‘lsa rele yoqiladi. QO‘LDA rejim operatorga to‘liq boshqaruv beradi.',
              style: theme.textTheme.bodyMedium?.copyWith(
                color: theme.colorScheme.onSurfaceVariant,
              ),
            ),
            const SizedBox(height: 18),
            Wrap(
              spacing: 10,
              runSpacing: 10,
              children: [
                _FactChip(
                  label: 'Amaldagi rejim',
                  value: appliedMode.displayLabel,
                  color: theme.colorScheme.primary,
                ),
                _FactChip(
                  label: 'Amaldagi chegara',
                  value: '$appliedThreshold%',
                  color: theme.colorScheme.tertiary,
                ),
                _FactChip(
                  label: 'Qo‘lda rele',
                  value: _relayStateLabel(appliedManualRelay),
                  color: theme.colorScheme.error,
                ),
              ],
            ),
            const SizedBox(height: 20),
            SegmentedButton<RelayControlMode>(
              segments: const [
                ButtonSegment(
                  value: RelayControlMode.auto,
                  label: Text('AVTO'),
                  icon: Icon(Icons.tune_rounded),
                ),
                ButtonSegment(
                  value: RelayControlMode.manual,
                  label: Text('QO‘LDA'),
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
                    'Avto chegara: $_draftThreshold%',
                    style: theme.textTheme.titleSmall?.copyWith(
                      fontWeight: FontWeight.w800,
                    ),
                  ),
                  const SizedBox(height: 6),
                  Text(
                    'Suv sathi $_draftThreshold% yoki undan past bo‘lsa rele YOQILADI.',
                    style: theme.textTheme.bodyMedium?.copyWith(
                      color: theme.colorScheme.onSurfaceVariant,
                    ),
                  ),
                  if (_isThresholdDirty) ...[
                    const SizedBox(height: 10),
                    Text(
                      'Kutilayotgan chegara: $_draftThreshold% (amaldagi: $appliedThreshold%)',
                      style: theme.textTheme.labelLarge?.copyWith(
                        color: theme.colorScheme.secondary,
                        fontWeight: FontWeight.w700,
                      ),
                    ),
                  ],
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
                                  nextThreshold != appliedThreshold;
                            });
                          }
                        : null,
                  ),
                  Align(
                    alignment: Alignment.centerRight,
                    child: Wrap(
                      spacing: 10,
                      runSpacing: 10,
                      children: [
                        if (_isThresholdDirty)
                          OutlinedButton.icon(
                            onPressed: () {
                              setState(() {
                                _draftThreshold = appliedThreshold;
                                _isThresholdDirty = false;
                              });
                            },
                            icon: const Icon(Icons.undo_rounded),
                            label: const Text('Bekor Qilish'),
                          ),
                        FilledButton.icon(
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
                          label: const Text('Chegarani Qo‘llash'),
                        ),
                      ],
                    ),
                  ),
                ],
              ),
            ),
            const SizedBox(height: 16),
            AnimatedContainer(
              duration: const Duration(milliseconds: 220),
              padding: const EdgeInsets.symmetric(horizontal: 16, vertical: 8),
              decoration: BoxDecoration(
                color: relayMode == RelayControlMode.manual
                    ? theme.colorScheme.errorContainer.withValues(alpha: 0.48)
                    : theme.colorScheme.surfaceContainerHighest.withValues(
                        alpha: 0.45,
                      ),
                borderRadius: BorderRadius.circular(22),
              ),
              child: SwitchListTile.adaptive(
                contentPadding: EdgeInsets.zero,
                title: const Text('Qo‘lda Rele'),
                subtitle: Text(
                  relayMode == RelayControlMode.manual
                      ? 'Operator boshqaruvi faol. Rele holatini majburan o‘zgartirish uchun switchdan foydalaning.'
                      : 'Releni to‘g‘ridan to‘g‘ri boshqarish uchun QO‘LDA rejimga o‘ting.',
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
            ),
            if (_hasDraftChanges) ...[
              const SizedBox(height: 16),
              Align(
                alignment: Alignment.centerRight,
                child: OutlinedButton.icon(
                  onPressed: _resetDraftsToApplied,
                  icon: const Icon(Icons.restore_rounded),
                  label: const Text('Barcha Qoralamani Tiklash'),
                ),
              ),
            ],
          ],
        ),
      ),
    );
  }

  Widget _buildBrokerDetailsCard(ThemeData theme) {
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
                    'Broker Ma’lumotlari',
                    style: theme.textTheme.titleMedium?.copyWith(
                      fontWeight: FontWeight.w800,
                    ),
                  ),
                ),
                OutlinedButton.icon(
                  onPressed: _isConnecting
                      ? null
                      : () => unawaited(_retryConnection()),
                  icon: const Icon(Icons.sync_rounded),
                  label: const Text('Qayta Ulanish'),
                ),
              ],
            ),
            const SizedBox(height: 16),
            _DetailRow(
              label: 'Broker',
              value: brokerDisplayLabel(_broker, _port),
            ),
            const SizedBox(height: 8),
            _DetailRow(label: 'Telemetriya', value: _telemetryTopic),
            const SizedBox(height: 8),
            _DetailRow(label: 'Boshqaruv', value: _controlTopic),
            const SizedBox(height: 8),
            _DetailRow(
              label: 'Bildirishnoma qoidasi',
              value: 'PAST / YUQORI sath ogohlantirishlari',
            ),
            const SizedBox(height: 8),
            _DetailRow(
              label: 'Avto qayta ulanish',
              value: 'Offline bo‘lsa har 5 soniyada',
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
                child: Row(
                  crossAxisAlignment: CrossAxisAlignment.start,
                  children: [
                    Icon(
                      Icons.error_outline_rounded,
                      color: theme.colorScheme.onErrorContainer,
                    ),
                    const SizedBox(width: 10),
                    Expanded(
                      child: Text(
                        _lastError!,
                        style: theme.textTheme.bodyMedium?.copyWith(
                          color: theme.colorScheme.onErrorContainer,
                        ),
                      ),
                    ),
                  ],
                ),
              ),
            ],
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
        return 'ULANMOQDA';
      case BrokerConnectionStatus.connected:
        return 'ULANGAN';
      case BrokerConnectionStatus.disconnected:
        return 'UZILGAN';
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

  String get displayLabel {
    switch (this) {
      case RelayControlMode.auto:
        return 'AVTO';
      case RelayControlMode.manual:
        return 'QO‘LDA';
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
      'Sath: ${reading.percent}% | Holat: ${_statusLabel(reading.status)}',
      details,
    );
  }
}

class _SystemInsight {
  const _SystemInsight({
    required this.title,
    required this.message,
    required this.icon,
    required this.color,
  });

  final String title;
  final String message;
  final IconData icon;
  final Color color;
}

class _BackdropGlow extends StatelessWidget {
  const _BackdropGlow({
    required this.alignment,
    required this.offset,
    required this.size,
    required this.color,
  });

  final Alignment alignment;
  final Offset offset;
  final double size;
  final Color color;

  @override
  Widget build(BuildContext context) {
    return IgnorePointer(
      child: Align(
        alignment: alignment,
        child: Transform.translate(
          offset: offset,
          child: Container(
            width: size,
            height: size,
            decoration: BoxDecoration(
              shape: BoxShape.circle,
              gradient: RadialGradient(
                colors: [color, color.withValues(alpha: 0)],
              ),
            ),
          ),
        ),
      ),
    );
  }
}

class _FactChip extends StatelessWidget {
  const _FactChip({
    required this.label,
    required this.value,
    required this.color,
  });

  final String label;
  final String value;
  final Color color;

  @override
  Widget build(BuildContext context) {
    final theme = Theme.of(context);

    return Container(
      padding: const EdgeInsets.symmetric(horizontal: 12, vertical: 10),
      decoration: BoxDecoration(
        color: color.withValues(alpha: 0.12),
        borderRadius: BorderRadius.circular(18),
        border: Border.all(color: color.withValues(alpha: 0.18)),
      ),
      child: Column(
        crossAxisAlignment: CrossAxisAlignment.start,
        mainAxisSize: MainAxisSize.min,
        children: [
          Text(
            label,
            style: theme.textTheme.labelMedium?.copyWith(
              color: theme.colorScheme.onSurfaceVariant,
            ),
          ),
          const SizedBox(height: 3),
          Text(
            value,
            style: theme.textTheme.labelLarge?.copyWith(
              color: color,
              fontWeight: FontWeight.w800,
            ),
          ),
        ],
      ),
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
