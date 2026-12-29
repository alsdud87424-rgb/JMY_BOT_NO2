#!/usr/bin/env bash
# 와이코프 관제탑 (PWA) — macOS / Linux 원클릭 실행
set -uo pipefail
cd "$(dirname "$0")"

export PORT="${PORT:-8000}"
export OPEN_BROWSER="${OPEN_BROWSER:-1}"

echo "=============================================================="
echo "  와이코프 관제탑 - 원클릭 실행 (macOS / Linux)"
echo "=============================================================="
echo

# 1) Python 확인
if ! command -v python3 >/dev/null 2>&1; then
  echo "[오류] python3 가 설치되어 있지 않습니다."
  echo "  - macOS: https://www.python.org/downloads/ 에서 설치 (또는 brew install python)"
  echo "  - Ubuntu/Debian: sudo apt install python3 python3-venv python3-pip"
  echo "  설치 후 이 스크립트를 다시 실행하세요."
  exit 1
fi
echo "[1/3] Python 확인: $(python3 --version)"

# 2) 가상환경 + 패키지
VENVPY=""
if [ -x ".venv/bin/python" ]; then
  VENVPY=".venv/bin/python"
else
  echo "[2/3] 첫 실행 준비: 가상환경(.venv) 만드는 중... (1~2분)"
  if python3 -m venv .venv >/dev/null 2>&1 && [ -x ".venv/bin/python" ]; then
    VENVPY=".venv/bin/python"
  else
    echo "[알림] 가상환경을 만들지 못해 시스템 python3 로 진행합니다."
  fi
fi
PYEXE="${VENVPY:-python3}"

echo "[2/3] 필요한 패키지 설치 확인 중 (flask, requests)..."
if ! "$PYEXE" -m pip install --quiet --disable-pip-version-check -r requirements.txt; then
  echo "[오류] 패키지 설치에 실패했습니다. 인터넷 연결을 확인하고 다시 실행해 주세요."
  echo "  (권한 문제라면: python3 -m pip install --user flask requests)"
  exit 1
fi

echo
echo "[3/3] 서버를 시작합니다. 잠시 후 브라우저가 자동으로 열립니다."
echo
echo "  * PC 브라우저 주소 : http://127.0.0.1:${PORT}"
echo "  * 같은 와이파이의 폰 : 서버가 표시하는 http://192.168.X.X:${PORT} 주소를 폰 크롬에서 여세요."
echo "  * 이 터미널을 닫으면 서버가 꺼집니다. (종료: Ctrl+C)"
echo "  * PC에서만 쓰려면 : HOST=127.0.0.1 ./start_mac_linux.sh"
echo
echo "=============================================================="
echo

exec "$PYEXE" app.py
