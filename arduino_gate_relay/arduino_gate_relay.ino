/*
 * Sentinel Nexus — Arduino Nano Gate Relay Controller
 * For LC Technology ESP8266 Relay v1.0 (STC15F104W 9600-baud serial controller)
 *
 * Wiring (remove the black ESP-01 Wi-Fi module from the blue relay board):
 *   Nano 5V  (Red)   -> Relay 5V
 *   Nano GND (Black) -> Relay GND
 *   Nano D2  (Green) -> Relay RX
 *   Nano D3  (White) -> Relay TX
 *
 * Accepts "OPEN\n" (or raw LC Tech hex A0 01 01 A2) over USB Serial at 9600 baud,
 * pulses the relay ON for 1.5 seconds, then turns it OFF.
 */

#include <SoftwareSerial.h>

const byte RELAY_ON[4]  = {0xA0, 0x01, 0x01, 0xA2};
const byte RELAY_OFF[4] = {0xA0, 0x01, 0x00, 0xA1};

// Send on both D2 and D3 sequentially so RX/TX silkscreen differences never block the click
SoftwareSerial relayOnD2(3, 2); // TX = D2
SoftwareSerial relayOnD3(2, 3); // TX = D3

String cmdBuf = "";

void sendRelayBytes(const byte cmd[4]) {
  relayOnD2.begin(9600);
  relayOnD2.write(cmd, 4);
  relayOnD2.flush();
  relayOnD2.end();

  delay(20);

  relayOnD3.begin(9600);
  relayOnD3.write(cmd, 4);
  relayOnD3.flush();
  relayOnD3.end();
}

void pulseGate(unsigned long holdMs = 1500) {
  digitalWrite(LED_BUILTIN, HIGH);
  sendRelayBytes(RELAY_ON);
  Serial.println("GATE_OPENING");
  delay(holdMs);
  sendRelayBytes(RELAY_OFF);
  digitalWrite(LED_BUILTIN, LOW);
  Serial.println("GATE_CLOSED");
}

void setup() {
  pinMode(LED_BUILTIN, OUTPUT);
  digitalWrite(LED_BUILTIN, LOW);
  Serial.begin(9600);
  delay(300);
  Serial.println("SENTINEL_NANO_READY");
}

void loop() {
  while (Serial.available() > 0) {
    int b = Serial.read();
    if (b == 0xA0) {
      // Raw LC Tech binary frame fallback (A0 01 01 A2)
      delay(10);
      byte rest[3] = {0, 0, 0};
      int idx = 0;
      while (Serial.available() > 0 && idx < 3) {
        rest[idx++] = Serial.read();
      }
      if (idx == 3 && rest[0] == 0x01 && rest[1] == 0x01) {
        pulseGate(1500);
      }
      continue;
    }

    char c = (char)b;
    if (c == '\n' || c == '\r') {
      cmdBuf.trim();
      cmdBuf.toUpperCase();
      if (cmdBuf == "OPEN" || cmdBuf == "TEST") {
        pulseGate(1500);
      }
      cmdBuf = "";
    } else if (cmdBuf.length() < 32) {
      cmdBuf += c;
    }
  }
}
