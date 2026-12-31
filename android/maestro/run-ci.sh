set -euo pipefail

apk="${1:?Pass the debug APK path}"
artifacts="${MAESTRO_ARTIFACTS:?Set the artifact directory}"
device="${ANDROID_SERIAL:-emulator-5554}"
port=18876
password=maestro-smoke-only

mkdir -p "$artifacts"
setsid .venv/bin/python android/maestro/fixture_gateway.py --port "$port" > "$artifacts/gateway.log" 2>&1 &
fixture_pid=$!

cleanup() {
  if (( $? != 0 )); then
    adb -s "$device" logcat -d -t 1500 > "$artifacts/logcat.log" 2>&1 || true
  fi
  kill -TERM -- "-$fixture_pid" 2>/dev/null || true
  wait "$fixture_pid" 2>/dev/null || true
}
trap cleanup EXIT

if ! curl --fail --silent --show-error --max-time 3 --retry 30 --retry-connrefused \
    --retry-delay 1 --retry-max-time 45 --header "X-Nanobot-Auth: $password" \
    --output /dev/null "http://127.0.0.1:$port/webui/bootstrap" \
    || ! kill -0 "$fixture_pid" 2>/dev/null; then
  cat "$artifacts/gateway.log"
  exit 1
fi

adb -s "$device" install -r "$apk"
maestro --device "$device" test \
  -e "GATEWAY_URL=http://10.0.2.2:$port" \
  -e "GATEWAY_PASSWORD=$password" \
  --format junit \
  --output "$artifacts/junit.xml" \
  --debug-output "$artifacts/debug" \
  android/maestro/flows
