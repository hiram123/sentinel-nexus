/*
 * Sentinel Nexus — Standalone ESP32-WROOM-32 Wi-Fi Gate Relay + Captive Portal
 *
 * Features:
 *  - Zero re-flashing when moving locations! On first boot (or if Wi-Fi is
 *    unreachable, or when holding BOOT for 3 seconds), it broadcasts a Wi-Fi
 *    hotspot named "Sentinel-Nexus-Gate" with a phone-friendly setup page to
 *    pick any 2.4 GHz Wi-Fi network & password.
 *  - Saves Wi-Fi + Render Cloud URL + Device Key permanently in flash.
 *  - Polls https://sentinel-nexus-h4lw.onrender.com/api/gate/poll every 1.5s.
 *  - Dual relay output so it works out of the box with:
 *      1) Blue LC Technology 5V Relay Board (STC15F104W 9600-baud hex):
 *           ESP32 D17 (TX2) -> Relay RX
 *           ESP32 GND       -> Relay GND
 *      2) Standard 1-channel relay modules:
 *           ESP32 D26 -> Active-HIGH relay IN
 *           ESP32 D27 -> Active-LOW  relay IN
 *      3) Onboard blue LED (GPIO 2) lights during every gate pulse.
 */

#include <WiFi.h>
#include <WebServer.h>
#include <DNSServer.h>
#include <Preferences.h>
#include <HTTPClient.h>
#include <WiFiClientSecure.h>

// ===================== HARDWARE PINS =====================
static const int PIN_RELAY_RX2     = 16;  // D16 (RX2)
static const int PIN_RELAY_TX2     = 17;  // D17 (TX2) -> Blue LC Tech Relay RX
static const int PIN_RELAY_HIGH    = 26;  // D26 -> Active-HIGH relay IN
static const int PIN_RELAY_LOW     = 27;  // D27 -> Active-LOW relay IN
static const int PIN_STATUS_LED    = 2;   // D2  -> Built-in blue LED
static const int PIN_BOOT_BUTTON   = 0;   // BOOT button (hold 3s for Wi-Fi setup)

// LC Technology ESP8266 5V Relay v1.0 (STC15F104W) 9600-baud hex frames
static const uint8_t LC_RELAY_ON[4]  = {0xA0, 0x01, 0x01, 0xA2};
static const uint8_t LC_RELAY_OFF[4] = {0xA0, 0x01, 0x00, 0xA1};

// ===================== DEFAULTS =====================
static const char* AP_SSID         = "Sentinel-Nexus-Gate";
static const char* DEFAULT_URL     = "https://sentinel-nexus-h4lw.onrender.com";
static const char* DEFAULT_KEY     = "sentinel2026";
static const char* DEFAULT_DEV_ID  = "esp32-gate-1";
static const uint32_t POLL_MS      = 1500;
static const uint32_t WIFI_WAIT_MS = 20000;
static const uint32_t AP_RETRY_MS  = 90000;

Preferences prefs;
WebServer server(80);
DNSServer dnsServer;

String cfgSsid;
String cfgPass;
String cfgUrl;
String cfgKey;
String cfgDevId;
uint32_t cfgPulseMs = 1500;

bool portalMode = false;
unsigned long portalStartedAt = 0;
unsigned long lastPollMs = 0;
unsigned long bootBtnDownSince = 0;
unsigned long lastLedBlinkMs = 0;
bool ledState = false;
uint32_t consecutiveErrors = 0;

// ===================== RELAY CONTROL =====================
void sendLcFrame(const uint8_t frame[4]) {
  Serial2.write(frame, 4);
  Serial2.flush();
  delay(35);
  Serial2.write(frame, 4);
  Serial2.flush();
}

void pulseGateRelay(const char* reason) {
  Serial.printf("[GATE] OPENING (%s) for %lu ms...\n", reason, (unsigned long)cfgPulseMs);
  digitalWrite(PIN_STATUS_LED, HIGH);
  digitalWrite(PIN_RELAY_HIGH, HIGH);
  digitalWrite(PIN_RELAY_LOW, LOW);
  sendLcFrame(LC_RELAY_ON);

  delay(cfgPulseMs);

  sendLcFrame(LC_RELAY_OFF);
  digitalWrite(PIN_RELAY_HIGH, LOW);
  digitalWrite(PIN_RELAY_LOW, HIGH);
  digitalWrite(PIN_STATUS_LED, LOW);
  Serial.println("[GATE] CLOSED.");
}

// ===================== CONFIG STORAGE =====================
void loadConfig() {
  prefs.begin("sentinel", true);
  cfgSsid    = prefs.getString("ssid", "");
  cfgPass    = prefs.getString("pass", "");
  cfgUrl     = prefs.getString("url", DEFAULT_URL);
  cfgKey     = prefs.getString("key", DEFAULT_KEY);
  cfgDevId   = prefs.getString("dev", DEFAULT_DEV_ID);
  cfgPulseMs = prefs.getUInt("pulse", 1500);
  prefs.end();

  cfgUrl.trim();
  while (cfgUrl.endsWith("/")) cfgUrl.remove(cfgUrl.length() - 1);
  if (cfgUrl.isEmpty()) cfgUrl = DEFAULT_URL;
  if (cfgKey.isEmpty()) cfgKey = DEFAULT_KEY;
  if (cfgDevId.isEmpty()) cfgDevId = DEFAULT_DEV_ID;
  if (cfgPulseMs < 300 || cfgPulseMs > 10000) cfgPulseMs = 1500;
}

void saveConfig(const String& ssid, const String& pass, const String& url,
                const String& key, const String& dev, uint32_t pulseMs) {
  prefs.begin("sentinel", false);
  prefs.putString("ssid", ssid);
  prefs.putString("pass", pass);
  prefs.putString("url", url);
  prefs.putString("key", key);
  prefs.putString("dev", dev);
  prefs.putUInt("pulse", pulseMs);
  prefs.end();
}

// ===================== HTML ESCAPE =====================
String htmlEsc(const String& s) {
  String out;
  out.reserve(s.length() + 16);
  for (size_t i = 0; i < s.length(); i++) {
    char c = s[i];
    if (c == '&') out += "&amp;";
    else if (c == '<') out += "&lt;";
    else if (c == '>') out += "&gt;";
    else if (c == '"') out += "&quot;";
    else out += c;
  }
  return out;
}

// ===================== CAPTIVE PORTAL WEB UI =====================
String buildPortalPage(const String& statusBanner = "") {
  int n = WiFi.scanNetworks(false, false);
  String options;
  for (int i = 0; i < n; i++) {
    String net = WiFi.SSID(i);
    if (net.isEmpty()) continue;
    int rssi = WiFi.RSSI(i);
    String sel = (net == cfgSsid) ? " selected" : "";
    options += "<option value=\"" + htmlEsc(net) + "\"" + sel + ">" +
               htmlEsc(net) + " (" + String(rssi) + " dBm)</option>";
  }
  WiFi.scanDelete();

  String page = R"HTML(<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8"/>
<meta name="viewport" content="width=device-width,initial-scale=1"/>
<title>Sentinel Nexus — Gate Wi-Fi Setup</title>
<style>
  *{box-sizing:border-box;font-family:-apple-system,BlinkMacSystemFont,Segoe UI,Roboto,sans-serif}
  body{margin:0;min-height:100vh;background:#030a18;color:#f1f5f9;display:flex;align-items:center;justify-content:center;padding:16px}
  .card{width:100%;max-width:420px;background:#071429;border:1.5px solid #00d4ff;border-radius:18px;padding:22px;box-shadow:0 0 30px rgba(0,212,255,.22)}
  h1{margin:0 0 4px;font-size:1.25rem;letter-spacing:.12em;text-align:center;color:#38e8ff}
  .sub{margin:0 0 18px;font-size:.78rem;text-align:center;color:#94a3b8;letter-spacing:.14em}
  label{display:block;font-size:.78rem;font-weight:700;color:#cbd5e1;margin:12px 0 5px;text-transform:uppercase;letter-spacing:.06em}
  input,select{width:100%;padding:11px 12px;border-radius:10px;border:1px solid #1e3a5f;background:#030b1a;color:#fff;font-size:.96rem}
  .btn{width:100%;margin-top:16px;padding:13px;border-radius:999px;border:none;background:linear-gradient(90deg,#00b4ff,#00e5ff);color:#021022;font-weight:800;font-size:1rem;cursor:pointer}
  .btn2{width:100%;margin-top:10px;padding:11px;border-radius:999px;border:1px solid #38e8ff;background:transparent;color:#38e8ff;font-weight:700;font-size:.92rem;cursor:pointer}
  .banner{padding:10px 12px;border-radius:10px;background:rgba(34,197,94,.16);border:1px solid #22c55e;color:#bbf7d0;font-size:.86rem;margin-bottom:12px;text-align:center}
  .hint{font-size:.76rem;color:#94a3b8;margin-top:4px}
</style>
</head>
<body>
<div class="card">
  <h1>SENTINEL NEXUS</h1>
  <div class="sub">WI-FI GATE RELAY SETUP</div>
)HTML";

  if (!statusBanner.isEmpty()) {
    page += "<div class=\"banner\">" + htmlEsc(statusBanner) + "</div>";
  }

  page += "<form method=\"POST\" action=\"/save\">";
  page += "<label>Select 2.4 GHz Wi-Fi Network</label>";
  page += "<select name=\"ssid_pick\" onchange=\"document.getElementById('ssid').value=this.value\">";
  page += "<option value=\"\">-- Choose nearby Wi-Fi --</option>" + options + "</select>";
  page += "<label>Wi-Fi Name (SSID)</label>";
  page += "<input id=\"ssid\" name=\"ssid\" required value=\"" + htmlEsc(cfgSsid) + "\" placeholder=\"Your 2.4 GHz Wi-Fi name\"/>";
  page += "<label>Wi-Fi Password</label>";
  page += "<input name=\"pass\" type=\"password\" value=\"" + htmlEsc(cfgPass) + "\" placeholder=\"Wi-Fi password\"/>";
  page += "<label>Sentinel Cloud URL</label>";
  page += "<input name=\"url\" required value=\"" + htmlEsc(cfgUrl) + "\"/>";
  page += "<label>Gate Device Key</label>";
  page += "<input name=\"key\" required value=\"" + htmlEsc(cfgKey) + "\"/>";
  page += "<label>Device Name</label>";
  page += "<input name=\"dev\" required value=\"" + htmlEsc(cfgDevId) + "\"/>";
  page += "<div class=\"hint\">Tip: Hold the ESP32 BOOT button for 3 seconds anytime to reopen this setup page.</div>";
  page += "<button class=\"btn\" type=\"submit\">Save &amp; Connect</button>";
  page += "</form>";
  page += "<form method=\"POST\" action=\"/test\"><button class=\"btn2\" type=\"submit\">Test Click Relay Now</button></form>";
  page += "</div></body></html>";
  return page;
}

void startPortal() {
  portalMode = true;
  portalStartedAt = millis();
  WiFi.disconnect(true);
  delay(150);
  WiFi.mode(WIFI_AP_STA);
  WiFi.softAP(AP_SSID);
  delay(200);
  IPAddress ip = WiFi.softAPIP();
  dnsServer.start(53, "*", ip);

  server.on("/", HTTP_GET, []() {
    server.send(200, "text/html; charset=utf-8", buildPortalPage());
  });
  server.on("/test", HTTP_POST, []() {
    pulseGateRelay("portal-test");
    server.send(200, "text/html; charset=utf-8", buildPortalPage("Relay pulsed ON/OFF! Did you hear the click?"));
  });
  server.on("/save", HTTP_POST, []() {
    String ssid = server.arg("ssid");
    ssid.trim();
    if (ssid.isEmpty()) ssid = server.arg("ssid_pick");
    String pass = server.arg("pass");
    String url  = server.arg("url");
    String key  = server.arg("key");
    String dev  = server.arg("dev");
    url.trim();
    key.trim();
    dev.trim();
    if (ssid.isEmpty()) {
      server.send(400, "text/html; charset=utf-8", buildPortalPage("Please enter or select a Wi-Fi name."));
      return;
    }
    saveConfig(ssid, pass, url.isEmpty() ? DEFAULT_URL : url,
               key.isEmpty() ? DEFAULT_KEY : key,
               dev.isEmpty() ? DEFAULT_DEV_ID : dev, cfgPulseMs);
    server.send(200, "text/html; charset=utf-8",
                "<html><body style='background:#030a18;color:#38e8ff;font-family:sans-serif;text-align:center;padding:40px'>"
                "<h2>Saved!</h2><p>Sentinel Nexus Gate is rebooting and connecting to <b>" + htmlEsc(ssid) +
                "</b>...</p></body></html>");
    delay(1500);
    ESP.restart();
  });
  server.onNotFound([]() {
    server.sendHeader("Location", String("http://") + WiFi.softAPIP().toString() + "/", true);
    server.send(302, "text/plain", "");
  });
  server.begin();

  Serial.println("====================================================");
  Serial.println("  SENTINEL NEXUS WI-FI SETUP PORTAL ACTIVE");
  Serial.printf("  1. Join Wi-Fi : %s (no password)\n", AP_SSID);
  Serial.printf("  2. Open URL   : http://%s\n", ip.toString().c_str());
  Serial.println("====================================================");
}

// ===================== WIFI CONNECTION =====================
bool connectSavedWifi() {
  if (cfgSsid.isEmpty()) {
    Serial.println("[WIFI] No Wi-Fi saved yet -> opening setup portal.");
    return false;
  }
  Serial.printf("[WIFI] Connecting to '%s'", cfgSsid.c_str());
  WiFi.mode(WIFI_STA);
  WiFi.setAutoReconnect(true);
  WiFi.setSleep(false);
  WiFi.begin(cfgSsid.c_str(), cfgPass.c_str());

  unsigned long start = millis();
  while (WiFi.status() != WL_CONNECTED && millis() - start < WIFI_WAIT_MS) {
    delay(250);
    digitalWrite(PIN_STATUS_LED, !digitalRead(PIN_STATUS_LED));
    Serial.print(".");
  }
  digitalWrite(PIN_STATUS_LED, LOW);
  Serial.println();

  if (WiFi.status() == WL_CONNECTED) {
    Serial.printf("[WIFI] Connected! IP: %s  RSSI: %d dBm\n",
                  WiFi.localIP().toString().c_str(), WiFi.RSSI());
    return true;
  }
  Serial.println("[WIFI] Could not connect -> opening setup portal.");
  return false;
}

// ===================== CLOUD POLLING =====================
void pollCloudGate() {
  if (WiFi.status() != WL_CONNECTED) {
    Serial.println("[WIFI] Reconnecting...");
    WiFi.reconnect();
    return;
  }

  WiFiClientSecure client;
  client.setInsecure();
  client.setTimeout(12);

  HTTPClient http;
  String pollUrl = cfgUrl + "/api/gate/poll?device=" + cfgDevId + "&key=" + cfgKey;
  if (!http.begin(client, pollUrl)) {
    Serial.println("[CLOUD] HTTP begin failed.");
    return;
  }
  http.setTimeout(12000);
  int code = http.GET();
  if (code == 200) {
    String body = http.getString();
    body.trim();
    if (consecutiveErrors > 0) {
      Serial.println("[CLOUD] Reconnected to Render gate queue!");
      consecutiveErrors = 0;
    }
    if (body.equalsIgnoreCase("OPEN")) {
      http.end();
      pulseGateRelay("cloud-open");
      return;
    }
  } else {
    consecutiveErrors++;
    if (consecutiveErrors <= 3 || consecutiveErrors % 10 == 0) {
      Serial.printf("[CLOUD] Poll HTTP %d (waiting for Render...)\n", code);
    }
  }
  http.end();
}

// ===================== SETUP & LOOP =====================
void setup() {
  pinMode(PIN_STATUS_LED, OUTPUT);
  pinMode(PIN_RELAY_HIGH, OUTPUT);
  pinMode(PIN_RELAY_LOW, OUTPUT);
  pinMode(PIN_BOOT_BUTTON, INPUT_PULLUP);

  digitalWrite(PIN_STATUS_LED, LOW);
  digitalWrite(PIN_RELAY_HIGH, LOW);
  digitalWrite(PIN_RELAY_LOW, HIGH);

  Serial.begin(115200);
  Serial2.begin(9600, SERIAL_8N1, PIN_RELAY_RX2, PIN_RELAY_TX2);
  delay(400);

  // Ensure LC Tech relay starts OFF
  sendLcFrame(LC_RELAY_OFF);

  Serial.println("\n====================================================");
  Serial.println("  SENTINEL NEXUS — ESP32 STANDALONE GATE RELAY");
  Serial.println("====================================================");
  loadConfig();
  Serial.printf("  Cloud URL : %s\n", cfgUrl.c_str());
  Serial.printf("  Device ID : %s\n", cfgDevId.c_str());
  Serial.printf("  Saved WiFi: %s\n", cfgSsid.isEmpty() ? "(none)" : cfgSsid.c_str());

  if (!connectSavedWifi()) {
    startPortal();
  } else {
    Serial.println("[CLOUD] Polling Render gate queue every 1.5s...");
  }
}

void checkBootButton() {
  if (digitalRead(PIN_BOOT_BUTTON) == LOW) {
    if (bootBtnDownSince == 0) bootBtnDownSince = millis();
    if (millis() - bootBtnDownSince >= 3000) {
      Serial.println("[BOOT] Held 3s -> launching Wi-Fi Setup Portal!");
      bootBtnDownSince = 0;
      if (!portalMode) startPortal();
    }
  } else {
    bootBtnDownSince = 0;
  }
}

void checkUsbSerialCommands() {
  if (Serial.available()) {
    String cmd = Serial.readStringUntil('\n');
    cmd.trim();
    if (cmd.equalsIgnoreCase("OPEN") || cmd.equalsIgnoreCase("TEST")) {
      pulseGateRelay("usb-serial");
    } else if (cmd.equalsIgnoreCase("PORTAL")) {
      startPortal();
    } else if (cmd.equalsIgnoreCase("RESETWIFI")) {
      prefs.begin("sentinel", false);
      prefs.clear();
      prefs.end();
      Serial.println("[CFG] Cleared saved Wi-Fi. Rebooting...");
      delay(500);
      ESP.restart();
    }
  }
}

void loop() {
  checkBootButton();
  checkUsbSerialCommands();

  if (portalMode) {
    dnsServer.processNextRequest();
    server.handleClient();
    // Slow heartbeat blink while in Wi-Fi setup mode
    if (millis() - lastLedBlinkMs > 600) {
      lastLedBlinkMs = millis();
      ledState = !ledState;
      digitalWrite(PIN_STATUS_LED, ledState);
    }
    // If a saved Wi-Fi exists (e.g., temporary router outage) and no phone is connected, retry periodically
    if (!cfgSsid.isEmpty() && WiFi.softAPgetStationNum() == 0 && (millis() - portalStartedAt > AP_RETRY_MS)) {
      Serial.println("[WIFI] Retrying saved Wi-Fi after router outage...");
      ESP.restart();
    }
    delay(10);
    return;
  }

  if (millis() - lastPollMs >= POLL_MS) {
    lastPollMs = millis();
    pollCloudGate();
  }
  delay(10);
}
