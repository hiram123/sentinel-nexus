# Deploying Sentinel Nexus Permanently Online (Free on Render)

## 1. Push to GitHub (Private Repo)
```bash
cd ~/.gemini/antigravity/scratch/sentinel-nexus
git init
git add .
git commit -m "Initial Sentinel Nexus cloud build"
```
Create a **private** repository on GitHub (e.g. `sentinel-nexus`) and push it there (`.env` and `*.db` are automatically ignored by `.gitignore`).

## 2. Deploy Free on Render
1. Sign up free at **https://render.com** (no credit card needed) and connect your GitHub account.
2. Click **New → Blueprint** (or **New → Web Service**), pick your `sentinel-nexus` repo.
3. Add these Environment Variables in Render:
   - `META_PHONE_NUMBER_ID` = `1628750646979081`
   - `META_ACCESS_TOKEN` = *(your permanent Meta System User token)*
   - `META_WEBHOOK_VERIFY_TOKEN` = `sentinel_nexus_verify`
   - `ADMIN_PIN` = *(choose a 4–6 digit PIN for you and your partner)*
   - `GATE_DEVICE_KEY` = *(pick a secret word/key for your ESP-01 Wi-Fi relay)*
4. Deploy! Render gives you a permanent HTTPS link like `https://sentinel-nexus.onrender.com`.

## 3. Update Meta Webhook Once
In **Meta Developer Dashboard → Step 2 → Configure Webhooks**, update **Callback URL** to:
`https://sentinel-nexus.onrender.com/webhook` (Verify Token: `sentinel_nexus_verify`).

## 4. Install on Your & Your Partner's Phones
Open `https://sentinel-nexus.onrender.com` in Chrome (Android) or Safari (iPhone), enter your `ADMIN_PIN`, and tap **Add to Home Screen**.

## 5. Flash Standalone ESP-01 Wi-Fi Relay
Open `esp01_wifi_gate_relay/esp01_wifi_gate_relay.ino` in Arduino IDE, set your Wi-Fi credentials, Render URL, and `GATE_DEVICE_KEY`, set your USB-to-TTL jumper to **3.3V**, flash the ESP-01, plug it back into the blue relay board, and power with 5V DC.
