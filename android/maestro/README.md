# Android UI smoke test

`flows/gateway-chat.yaml` exercises the installed APK against a real nanobot gateway: manually connect using a password, send a message from the empty Topics screen to open a new topic, and check that the expected reply arrives and the turn finishes. The gateway uses a local deterministic model fixture, with no model API key or external service.

## Run locally

Use a disposable, English-language Android Emulator (API 35 recommended) with ADB and Maestro installed, and a Python environment with this checkout of nanobot installed. Run these commands from the repository root.

1. In one terminal, start the fixture and wait for the WebSocket channel to listen:

   ```sh
   python android/maestro/fixture_gateway.py
   ```

2. In another terminal, run `adb devices` and substitute your disposable emulator's serial for `emulator-5556` below. Build the debug APK from this checkout before installing it.

   ```sh
   adb -s emulator-5556 install -r android/app/build/outputs/apk/debug/app-debug.apk
   maestro --device emulator-5556 test \
     -e GATEWAY_URL=http://10.0.2.2:18876 \
     -e GATEWAY_PASSWORD=maestro-smoke-only \
     --format junit \
     --output /tmp/nanobot-maestro-junit.xml \
     --debug-output /tmp/nanobot-maestro-debug \
     android/maestro/flows/gateway-chat.yaml
   ```

`10.0.2.2` reaches the host loopback from the Android Emulator. The test clears app data, including saved gateway profiles, on the selected device. Do not run it on a personal device or point it at a personal gateway. Stop the fixture with Ctrl+C; its workspace is temporary.

The JUnit report records pass/fail, and the debug directory holds Maestro logs and failure artifacts. This flow does not cover QR pairing, reconnects, theme contrast, or other feature areas.

## GitHub Actions

The Android workflow installs its debug APK on an API 35 emulator and runs the flows in this directory against the fixture gateway. It does not use repository secrets or an external gateway. Download `nanobot-android-maestro` from the run for the JUnit report, gateway log, and any failure artifacts.
