#include <Arduino.h>
#include <ArduinoJson.h>
#include <HTTPClient.h>
#include <PubSubClient.h>
#include <WiFi.h>
#include <WiFiClientSecure.h>

namespace {

constexpr uint8_t WATER_SENSOR_PIN = 34;
constexpr uint8_t RELAY_PIN = 26;

constexpr unsigned long SENSOR_READ_INTERVAL_MS = 2000;
constexpr unsigned long WIFI_RETRY_INTERVAL_MS = 10000;
constexpr unsigned long WIFI_DIAGNOSTIC_INTERVAL_MS = 15000;
constexpr unsigned long WIFI_SCAN_INTERVAL_MS = 30000;
constexpr unsigned long MQTT_RETRY_INTERVAL_MS = 5000;
constexpr unsigned long TELEGRAM_ALERT_INTERVAL_MS = 300000;
constexpr unsigned long TELEGRAM_POSTPONE_LOG_INTERVAL_MS = 30000;
constexpr long NTP_GMT_OFFSET_SECONDS = 5 * 3600;  // UTC+5
constexpr int NTP_DAYLIGHT_OFFSET_SECONDS = 0;

const char* WIFI_SSID = "998935580311";
const char* WIFI_PASSWORD = "Bahrom0311";

const char* MQTT_BROKER = "mqtt.boos.uz";
constexpr uint16_t MQTT_PORT = 443;
const char* MQTT_TELEMETRY_TOPIC = "suv/sath";
const char* MQTT_CONTROL_TOPIC = "suv/control";

// Let's Encrypt ISRG Root X1.
// Source: https://letsencrypt.org/certs/isrgrootx1.pem
const char MQTT_ROOT_CA[] PROGMEM = R"EOF(
-----BEGIN CERTIFICATE-----
MIIFazCCA1OgAwIBAgIRAIIQz7DSQONZRGPgu2OCiwAwDQYJKoZIhvcNAQELBQAw
TzELMAkGA1UEBhMCVVMxKTAnBgNVBAoTIEludGVybmV0IFNlY3VyaXR5IFJlc2Vh
cmNoIEdyb3VwMRUwEwYDVQQDEwxJU1JHIFJvb3QgWDEwHhcNMTUwNjA0MTEwNDM4
WhcNMzUwNjA0MTEwNDM4WjBPMQswCQYDVQQGEwJVUzEpMCcGA1UEChMgSW50ZXJu
ZXQgU2VjdXJpdHkgUmVzZWFyY2ggR3JvdXAxFTATBgNVBAMTDElTUkcgUm9vdCBY
MTCCAiIwDQYJKoZIhvcNAQEBBQADggIPADCCAgoCggIBAK3oJHP0FDfzm54rVygc
h77ct984kIxuPOZXoHj3dcKi/vVqbvYATyjb3miGbESTtrFj/RQSa78f0uoxmyF+
0TM8ukj13Xnfs7j/EvEhmkvBioZxaUpmZmyPfjxwv60pIgbz5MDmgK7iS4+3mX6U
A5/TR5d8mUgjU+g4rk8Kb4Mu0UlXjIB0ttov0DiNewNwIRt18jA8+o+u3dpjq+sW
T8KOEUt+zwvo/7V3LvSye0rgTBIlDHCNAymg4VMk7BPZ7hm/ELNKjD+Jo2FR3qyH
B5T0Y3HsLuJvW5iB4YlcNHlsdu87kGJ55tukmi8mxdAQ4Q7e2RCOFvu396j3x+UC
B5iPNgiV5+I3lg02dZ77DnKxHZu8A/lJBdiB3QW0KtZB6awBdpUKD9jf1b0SHzUv
KBds0pjBqAlkd25HN7rOrFleaJ1/ctaJxQZBKT5ZPt0m9STJEadao0xAH0ahmbWn
OlFuhjuefXKnEgV4We0+UXgVCwOPjdAvBbI+e0ocS3MFEvzG6uBQE3xDk3SzynTn
jh8BCNAw1FtxNrQHusEwMFxIt4I7mKZ9YIqioymCzLq9gwQbooMDQaHWBfEbwrbw
qHyGO0aoSCqI3Haadr8faqU9GY/rOPNk3sgrDQoo//fb4hVC1CLQJ13hef4Y53CI
rU7m2Ys6xt0nUW7/vGT1M0NPAgMBAAGjQjBAMA4GA1UdDwEB/wQEAwIBBjAPBgNV
HRMBAf8EBTADAQH/MB0GA1UdDgQWBBR5tFnme7bl5AFzgAiIyBpY9umbbjANBgkq
hkiG9w0BAQsFAAOCAgEAVR9YqbyyqFDQDLHYGmkgJykIrGF1XIpu+ILlaS/V9lZL
ubhzEFnTIZd+50xx+7LSYK05qAvqFyFWhfFQDlnrzuBZ6brJFe+GnY+EgPbk6ZGQ
3BebYhtF8GaV0nxvwuo77x/Py9auJ/GpsMiu/X1+mvoiBOv/2X/qkSsisRcOj/KK
NFtY2PwByVS5uCbMiogziUwthDyC3+6WVwW6LLv3xLfHTjuCvjHIInNzktHCgKQ5
ORAzI4JMPJ+GslWYHb4phowim57iaztXOoJwTdwJx4nLCgdNbOhdjsnvzqvHu7Ur
TkXWStAmzOVyyghqpZXjFaH3pO3JLF+l+/+sKAIuvtd7u+Nxe5AW0wdeRlN8NwdC
jNPElpzVmbUq4JUagEiuTDkHzsxHpFKVK7q4+63SM1N95R1NbdWhscdCb+ZAJzVc
oyi3B43njTOQ5yOf+1CceWxG1bQVs5ZufpsMljq4Ui0/1lvh+wjChP4kqKOJ2qxq
4RgqsahDYVvTH9w7jXbyLeiNdd8XM2w9U/t7y0Ff/9yi0GE44Za4rF2LN9d11TPA
mRGunUHBcnWEvgJBQl9nJEiU0Zsnvgc/ubhPgXRR4Xq37Z0j4r7g1SgEEzwxA57d
emyPxgcYxn/eR44/KJ4EBs+lVDR3veyJm+kXQ99b21/+jh5Xos1AnX5iItreGCc=
-----END CERTIFICATE-----
)EOF";

const char* TELEGRAM_BOT_TOKEN = "8547305850:AAEb5Pyc5RQtxRUNETjTOI6BLGAzgTYIYWA";
const char* TELEGRAM_CHAT_ID = "5146421024";

WiFiClientSecure mqttTransport;
PubSubClient mqttClient(mqttTransport);

unsigned long lastSensorReadMs = 0;
unsigned long lastWifiAttemptMs = 0;
unsigned long lastWifiDiagnosticMs = 0;
unsigned long lastWifiScanMs = 0;
unsigned long lastMqttAttemptMs = 0;
unsigned long lastTelegramAlertMs = 0;
unsigned long lastTelegramPostponeLogMs = 0;

bool hasPendingTelegramAlert = false;
bool hasSentTelegramAlert = false;
bool hasPendingStatePublish = false;

enum class WaterStatus {
  Unknown,
  Low,
  Medium,
  High,
};

enum class RelayMode {
  Auto,
  Manual,
};

struct WaterReading {
  int rawValue = 0;
  int percent = 0;
  WaterStatus status = WaterStatus::Unknown;
  bool relayOn = false;
};

WaterStatus previousStatus = WaterStatus::Unknown;
WaterReading pendingTelegramReading;
WaterReading latestReading;
RelayMode relayMode = RelayMode::Auto;
int relayAutoThresholdPercent = 30;
bool manualRelayOn = false;
bool hasLatestReading = false;

void queueTelegramAlertIfNeeded(const WaterReading& reading);

const char* statusToString(WaterStatus status) {
  switch (status) {
    case WaterStatus::Low:
      return "LOW";
    case WaterStatus::Medium:
      return "MEDIUM";
    case WaterStatus::High:
      return "HIGH";
    default:
      return "UNKNOWN";
  }
}

const char* relayModeToString(RelayMode mode) {
  switch (mode) {
    case RelayMode::Auto:
      return "AUTO";
    case RelayMode::Manual:
      return "MANUAL";
    default:
      return "AUTO";
  }
}

const char* wifiStatusToString(wl_status_t status) {
  switch (status) {
    case WL_NO_SHIELD:
      return "NO_SHIELD";
    case WL_IDLE_STATUS:
      return "IDLE";
    case WL_NO_SSID_AVAIL:
      return "NO_SSID_AVAIL";
    case WL_SCAN_COMPLETED:
      return "SCAN_COMPLETED";
    case WL_CONNECTED:
      return "CONNECTED";
    case WL_CONNECT_FAILED:
      return "CONNECT_FAILED";
    case WL_CONNECTION_LOST:
      return "CONNECTION_LOST";
    case WL_DISCONNECTED:
      return "DISCONNECTED";
    default:
      return "UNKNOWN";
  }
}

const char* wifiDisconnectReasonToString(uint8_t reason) {
  switch (reason) {
    case 2:
      return "AUTH_EXPIRE";
    case 4:
      return "ASSOC_EXPIRE";
    case 15:
      return "4WAY_HANDSHAKE_TIMEOUT";
    case 201:
      return "NO_AP_FOUND";
    case 202:
      return "AUTH_FAIL";
    case 203:
      return "ASSOC_FAIL";
    case 204:
      return "HANDSHAKE_TIMEOUT";
    default:
      return "UNKNOWN";
  }
}

bool isAlertStatus(const WaterStatus status) {
  return status == WaterStatus::Low || status == WaterStatus::High;
}

void onWiFiEvent(WiFiEvent_t event, WiFiEventInfo_t info) {
  switch (event) {
    case ARDUINO_EVENT_WIFI_STA_START:
      Serial.println("WiFi station started.");
      break;
    case ARDUINO_EVENT_WIFI_STA_CONNECTED:
      Serial.printf("WiFi associated with SSID: %s\n", WIFI_SSID);
      break;
    case ARDUINO_EVENT_WIFI_STA_GOT_IP:
      Serial.printf("WiFi connected. IP: %s\n", WiFi.localIP().toString().c_str());
      break;
    case ARDUINO_EVENT_WIFI_STA_DISCONNECTED:
      Serial.printf("WiFi disconnected. reason=%u (%s)\n",
                    info.wifi_sta_disconnected.reason,
                    wifiDisconnectReasonToString(info.wifi_sta_disconnected.reason));
      break;
    default:
      break;
  }
}

void scanForConfiguredSsid() {
  Serial.printf("Scanning for target SSID '%s'...\n", WIFI_SSID);
  const int networkCount = WiFi.scanNetworks(false, true);

  if (networkCount < 0) {
    Serial.println("WiFi scan failed.");
    return;
  }

  Serial.printf("Visible WiFi networks: %d\n", networkCount);
  bool found = false;
  for (int i = 0; i < networkCount; ++i) {
    Serial.printf("  [%02d] SSID='%s' RSSI=%d dBm channel=%d encryption=%d\n",
                  i + 1,
                  WiFi.SSID(i).c_str(),
                  WiFi.RSSI(i),
                  WiFi.channel(i),
                  static_cast<int>(WiFi.encryptionType(i)));

    if (WiFi.SSID(i) == WIFI_SSID) {
      found = true;
      Serial.printf("Target SSID found. RSSI=%d dBm, channel=%d, encryption=%d\n",
                    WiFi.RSSI(i),
                    WiFi.channel(i),
                    static_cast<int>(WiFi.encryptionType(i)));
    }
  }

  if (!found) {
    Serial.println("Target SSID not found in scan.");
    Serial.println("ESP32 only supports 2.4GHz WiFi. Check hotspot/router mode.");
  }

  WiFi.scanDelete();
}

String getFormattedTime() {
  struct tm timeInfo;
  if (getLocalTime(&timeInfo, 100)) {
    char buffer[16];
    strftime(buffer, sizeof(buffer), "%H:%M:%S", &timeInfo);
    return String(buffer);
  }

  // Fallback to uptime if NTP is not available yet.
  const unsigned long totalSeconds = millis() / 1000;
  const unsigned long hours = (totalSeconds / 3600) % 24;
  const unsigned long minutes = (totalSeconds / 60) % 60;
  const unsigned long seconds = totalSeconds % 60;

  char buffer[16];
  snprintf(buffer, sizeof(buffer), "%02lu:%02lu:%02lu", hours, minutes, seconds);
  return String(buffer);
}

void applyRelayState(const bool relayOn) {
  digitalWrite(RELAY_PIN, relayOn ? HIGH : LOW);
}

WaterStatus classifyWaterStatus(const int percent) {
  if (percent <= 30) {
    return WaterStatus::Low;
  }

  if (percent <= 70) {
    return WaterStatus::Medium;
  }

  return WaterStatus::High;
}

bool computeRelayStateForLevel(const int percent) {
  if (relayMode == RelayMode::Manual) {
    return manualRelayOn;
  }

  return percent <= relayAutoThresholdPercent;
}

int readAveragedSensorRaw() {
  long total = 0;

  for (int sample = 0; sample < 8; ++sample) {
    total += analogRead(WATER_SENSOR_PIN);
    delay(5);
  }

  return static_cast<int>(total / 8);
}

WaterReading readWaterLevel() {
  WaterReading reading;
  reading.rawValue = readAveragedSensorRaw();
  reading.percent = constrain(map(reading.rawValue, 0, 4095, 0, 100), 0, 100);
  reading.status = classifyWaterStatus(reading.percent);
  reading.relayOn = computeRelayStateForLevel(reading.percent);

  return reading;
}

String buildMqttPayload(const WaterReading& reading) {
  StaticJsonDocument<192> document;
  document["level"] = reading.percent;
  document["percent"] = reading.percent;
  document["status"] = statusToString(reading.status);
  document["relay"] = reading.relayOn;
  document["mode"] = relayModeToString(relayMode);
  document["threshold"] = relayAutoThresholdPercent;
  document["manualRelay"] = manualRelayOn;

  String payload;
  serializeJson(document, payload);
  return payload;
}

void publishMqttReading(const WaterReading& reading) {
  if (!mqttClient.connected()) {
    Serial.println("MQTT not connected. Skipping publish.");
    return;
  }

  const String payload = buildMqttPayload(reading);
  const bool published = mqttClient.publish(MQTT_TELEMETRY_TOPIC, payload.c_str(), true);

  if (published) {
    Serial.printf(
        "Published to MQTT -> raw: %d, percent: %d, status: %s, relay: %s\n",
        reading.rawValue,
        reading.percent,
        statusToString(reading.status),
        reading.relayOn ? "ON" : "OFF");
  } else {
    Serial.println("Failed to publish MQTT payload.");
  }
}

void publishLatestState(const bool queueAlerts) {
  WaterReading reading = readWaterLevel();
  latestReading = reading;
  hasLatestReading = true;
  applyRelayState(reading.relayOn);

  if (queueAlerts) {
    queueTelegramAlertIfNeeded(reading);
  }

  publishMqttReading(reading);
}

bool sendTelegramAlert(const WaterReading& reading) {
  if (WiFi.status() != WL_CONNECTED) {
    const unsigned long now = millis();
    if (lastTelegramPostponeLogMs == 0 ||
        now - lastTelegramPostponeLogMs >= TELEGRAM_POSTPONE_LOG_INTERVAL_MS) {
      Serial.println("WiFi is disconnected. Telegram alert postponed.");
      lastTelegramPostponeLogMs = now;
    }
    return false;
  }

  WiFiClientSecure secureClient;
  secureClient.setInsecure();

  HTTPClient http;
  const String url =
      String("https://api.telegram.org/bot") + TELEGRAM_BOT_TOKEN + "/sendMessage";

  if (!http.begin(secureClient, url)) {
    Serial.println("Failed to open Telegram API connection.");
    return false;
  }

  http.addHeader("Content-Type", "application/json");

  StaticJsonDocument<256> document;
  document["chat_id"] = TELEGRAM_CHAT_ID;
  document["text"] = String("⚠️ Suv sathi ogohlantirish!\n") +
                     "Sath: " + String(reading.percent) + "%\n" +
                     "Holat: " + statusToString(reading.status) + "\n" +
                     "Vaqt: " + getFormattedTime();

  String requestBody;
  serializeJson(document, requestBody);

  const int httpCode = http.POST(requestBody);
  const String response = http.getString();
  http.end();

  if (httpCode > 0 && httpCode < 300) {
    Serial.printf("Telegram alert sent successfully. HTTP %d\n", httpCode);
    return true;
  }

  Serial.printf("Telegram alert failed. HTTP %d, response: %s\n",
                httpCode,
                response.c_str());
  return false;
}

void queueTelegramAlertIfNeeded(const WaterReading& reading) {
  if (reading.status != previousStatus && isAlertStatus(reading.status)) {
    pendingTelegramReading = reading;
    hasPendingTelegramAlert = true;
    Serial.printf("Alert queued for status %s at %d%%\n",
                  statusToString(reading.status),
                  reading.percent);
  }

  previousStatus = reading.status;
}

void processPendingTelegramAlert() {
  if (!hasPendingTelegramAlert) {
    return;
  }

  const unsigned long now = millis();
  if (hasSentTelegramAlert &&
      now - lastTelegramAlertMs < TELEGRAM_ALERT_INTERVAL_MS) {
    return;
  }

  if (sendTelegramAlert(pendingTelegramReading)) {
    lastTelegramAlertMs = now;
    hasSentTelegramAlert = true;
    hasPendingTelegramAlert = false;
  }
}

void ensureWiFiConnected() {
  if (WiFi.status() == WL_CONNECTED) {
    return;
  }

  const unsigned long now = millis();
  if (lastWifiScanMs == 0 ||
      now - lastWifiScanMs >= WIFI_SCAN_INTERVAL_MS) {
    scanForConfiguredSsid();
    lastWifiScanMs = now;
  }

  if (lastWifiDiagnosticMs == 0 ||
      now - lastWifiDiagnosticMs >= WIFI_DIAGNOSTIC_INTERVAL_MS) {
    Serial.printf("WiFi status: %s\n", wifiStatusToString(WiFi.status()));
    lastWifiDiagnosticMs = now;
  }

  if (lastWifiAttemptMs != 0 &&
      now - lastWifiAttemptMs < WIFI_RETRY_INTERVAL_MS) {
    return;
  }

  lastWifiAttemptMs = now;
  Serial.printf("Connecting to WiFi SSID: %s\n", WIFI_SSID);
  WiFi.disconnect();
  WiFi.begin(WIFI_SSID, WIFI_PASSWORD);
}

String buildMqttClientId() {
  uint64_t chipId = ESP.getEfuseMac();
  char clientId[32];
  snprintf(clientId,
           sizeof(clientId),
           "esp32-suv-%04X%08X",
           static_cast<uint16_t>(chipId >> 32),
           static_cast<uint32_t>(chipId));
  return String(clientId);
}

void ensureMqttConnected() {
  if (WiFi.status() != WL_CONNECTED || mqttClient.connected()) {
    return;
  }

  const unsigned long now = millis();
  if (lastMqttAttemptMs != 0 &&
      now - lastMqttAttemptMs < MQTT_RETRY_INTERVAL_MS) {
    return;
  }

  lastMqttAttemptMs = now;
  const String clientId = buildMqttClientId();

  Serial.printf("Connecting to MQTT broker %s:%u\n", MQTT_BROKER, MQTT_PORT);
  if (mqttClient.connect(clientId.c_str())) {
    Serial.println("MQTT connected successfully.");
    mqttClient.subscribe(MQTT_CONTROL_TOPIC);
    Serial.printf("Subscribed to MQTT topic: %s\n", MQTT_CONTROL_TOPIC);
    hasPendingStatePublish = true;
  } else {
    Serial.printf("MQTT connection failed, state=%d\n", mqttClient.state());
  }
}

RelayMode parseRelayMode(const String& value) {
  if (value.equalsIgnoreCase("MANUAL")) {
    return RelayMode::Manual;
  }

  return RelayMode::Auto;
}

void onMqttMessage(char* topic, byte* payload, unsigned int length) {
  if (strcmp(topic, MQTT_CONTROL_TOPIC) != 0) {
    return;
  }

  String payloadText;
  payloadText.reserve(length);
  for (unsigned int i = 0; i < length; ++i) {
    payloadText += static_cast<char>(payload[i]);
  }

  StaticJsonDocument<192> document;
  const DeserializationError error = deserializeJson(document, payloadText);
  if (error) {
    Serial.printf("Invalid control payload: %s\n", error.c_str());
    return;
  }

  if (document.containsKey("mode")) {
    relayMode = parseRelayMode(document["mode"].as<String>());
  }

  if (document.containsKey("threshold")) {
    relayAutoThresholdPercent =
        constrain(document["threshold"].as<int>(), 0, 100);
  }

  if (document.containsKey("relay")) {
    manualRelayOn = document["relay"].as<bool>();
  }

  Serial.printf("Control updated -> mode=%s threshold=%d relay=%s\n",
                relayModeToString(relayMode),
                relayAutoThresholdPercent,
                manualRelayOn ? "ON" : "OFF");
  hasPendingStatePublish = true;
}

void configureTime() {
  configTime(
      NTP_GMT_OFFSET_SECONDS,
      NTP_DAYLIGHT_OFFSET_SECONDS,
      "pool.ntp.org",
      "time.google.com",
      "time.windows.com");
}

void appSetup() {
  Serial.begin(115200);
  delay(500);

  pinMode(RELAY_PIN, OUTPUT);
  applyRelayState(false);

  analogReadResolution(12);
  analogSetPinAttenuation(WATER_SENSOR_PIN, ADC_11db);

  WiFi.mode(WIFI_STA);
  WiFi.setAutoReconnect(true);
  WiFi.persistent(false);
  WiFi.setSleep(false);
  WiFi.onEvent(onWiFiEvent);

  scanForConfiguredSsid();

  mqttTransport.setCACert(MQTT_ROOT_CA);
  mqttClient.setServer(MQTT_BROKER, MQTT_PORT);
  mqttClient.setCallback(onMqttMessage);
  mqttClient.setBufferSize(256);
  mqttClient.setKeepAlive(30);

  configureTime();
  ensureWiFiConnected();

  Serial.println("Automatic Water Level Monitoring System started.");
}

void appLoop() {
  ensureWiFiConnected();

  if (WiFi.status() == WL_CONNECTED) {
    ensureMqttConnected();
  }

  mqttClient.loop();

  if (hasPendingStatePublish) {
    hasPendingStatePublish = false;
    publishLatestState(false);
  }

  const unsigned long now = millis();
  if (now - lastSensorReadMs >= SENSOR_READ_INTERVAL_MS) {
    lastSensorReadMs = now;
    publishLatestState(true);
  }

  if (hasPendingTelegramAlert) {
    processPendingTelegramAlert();
  }
}

}  // namespace

void setup() {
  appSetup();
}

void loop() {
  appLoop();
}
