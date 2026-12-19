# Suv — Water Monitoring

Two halves of one water-monitoring system: ESP32 firmware that reads the sensors
and a Flutter app that displays them.

[![PlatformIO](https://img.shields.io/badge/PlatformIO-ESP32-FF7F00?logo=platformio&logoColor=white)](IoT/)
[![Flutter](https://img.shields.io/badge/Flutter-mobile-02569B?logo=flutter&logoColor=white)](mobile/)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

## Layout

| Path | What |
|---|---|
| `IoT/` | ESP32 firmware — PlatformIO, `src/main.cpp` |
| `mobile/` | Flutter client, builds for Android, iOS, desktop and web |

## Build

```bash
# firmware
cd IoT && pio run -t upload && pio device monitor

# app
cd mobile && flutter pub get && flutter run
```

## License

Apache-2.0 — see [LICENSE](LICENSE).
