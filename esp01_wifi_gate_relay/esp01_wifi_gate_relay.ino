/*
 * Sentinel Nexus — Standalone ESP-01 (ESP8266) Wi-Fi Gate Relay
 * For LC Technology ESP8266 5V Relay Module (STC15F104W 9600-baud serial controller)
 *
 * FLASHING WIRING (IMPORTANT: set FT232RL / CH340G jumper to 3.3V ONLY!):
 *   Adapter 3.3V -> ESP-01 VCC and CH_PD (EN)
 *   Adapter GND  -> ESP-01 GND and GPIO0 (tie GPIO0 to GND only while flashing!)
 *   Adapter TX   -> ESP-01 RX
 *   Adapter RX   -> ESP-01 TX
 *
 * NORMAL OPERATION:
 *   1. Disconnect programmer and plug ESP-01 back into the blue LC Technology 5V relay board.
 *   2. Supply 5V DC to IN+ / IN- on the blue relay board.
 *   3. ESP-01 joins your Wi-Fi and polls your Sentinel Nexus cloud URL every 1.5s.
 *   4. When WhatsApp Approve Gate or Test Open Gate fires, the relay clicks ON for 1.5s then OFF.
 */

#include <ESP8266WiFi.h>
#include <ESP8266HTTPClient.h>
#include <WiFiClientSecureBearSSL.h>

// ======= EDIT THESE 4 LINES BEFORE FLASHING =======
const char* WIFI_SSID       = "YOUR_WIFI_NAME";
const char* WIFI_PASSWORD   = "YOUR_WIFI_PASSWORD";
const char* SERVER_BASE_URL = "https://sentinel-nexus.onrender.com"; // no trailing slash
const char* GATE_DEVICE_KEY = "sentinel_gate_key";                   // must match GATE_DEVICE_KEY env var
// ==================================================

const unsigned long POLL_INTERVAL_MS = 1500;
const unsigned long RELAY_HOLD_MS    = 1500;

// LC Technology STC15F104W 9600-baud relay commands
const byte RELAY_ON[4]  = {0xA0, 0x01, 0x01, 0xA2};
const byte RELAY_OFF[4] = {0xA0, 0x01, 0x00, 0xA1};

unsigned long lastPollMs = 0;

void pulseRelay() {
  Serial.write(RELAY_ON, 4);
  Serial.flush();
  delay(RELAY_HOLD_MS);
  Serial.write(RELAY_OFF, 4);
  Serial.flush();
}

void ensureWiFi() {
  if (WiFi.status() == WL_CONNECTED) return;
  WiFi.mode(WIFI_STA);
  WiFi.begin(WIFI_SSID, WIFI_PASSWORD);
  unsigned long start = millis();
  while (WiFi.status() != WL_CONNECTED && millis() - start < 15000) {
    delay(300);
  }
}

void setup() {
  // STC15F104W on the blue LC Technology board communicates at exactly 9600 baud
  Serial.begin(9600);
  delay(500);
  // Ensure relay starts OFF
  Serial.write(RELAY_OFF, 4);
  ensureWiFi();
}

void loop() {
  ensureWiFi();
  if (WiFi.status() != WL_CONNECTED) {
    delay(1000);
    return;
  }

  unsigned long now = millis();
  if (now - lastPollMs < POLL_INTERVAL_MS) {
    delay(50);
    return;
  }
  lastPollMs = now;

  std::unique_ptr<BearSSL::WiFiClientSecure> client(new BearSSL::WiFiClientSecure);
  client->setInsecure(); // Lightweight TLS for ESP-01 (1MB flash / limited RAM)

  HTTPClient https;
  String url = String(SERVER_BASE_URL) + "/api/gate/poll?device=esp01-main&key=" + GATE_DEVICE_KEY;
  if (https.begin(*client, url)) {
    https.setTimeout(6000);
    int code = https.GET();
    if (code == HTTP_CODE_OK) {
      String payload = https.getString();
      payload.trim();
      if (payload == "OPEN") {
        pulseRelay();
      }
    }
    https.end();
  }
}
