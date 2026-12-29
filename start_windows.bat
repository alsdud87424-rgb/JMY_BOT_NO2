@echo off
chcp 65001 >nul
setlocal EnableExtensions
cd /d "%~dp0"
title 와이코프 관제탑 (PWA)

echo ==============================================================
echo   와이코프 관제탑 - 원클릭 실행 (Windows)
echo ==============================================================
echo.

if not defined PORT set "PORT=8000"

set "PY="
where py >nul 2>nul
if not errorlevel 1 set "PY=py -3"
if not defined PY (
  where python >nul 2>nul
  if not errorlevel 1 set "PY=python"
)
if not defined PY (
  echo [오류] Python 이 설치되어 있지 않습니다.
  echo   https://www.python.org/downloads/ 에서 내려받아 설치할 때
  echo   맨 아래 "Add python.exe to PATH" 를 꼭 체크하세요.
  echo   설치 후 이 파일을 다시 더블클릭하세요.
  echo.
  pause
  exit /b 1
)
echo [1/3] Python 확인:
%PY% --version

set "VENVPY="
if exist ".venv\Scripts\python.exe" (
  set "VENVPY=%CD%\.venv\Scripts\python.exe"
) else (
  echo [2/3] 첫 실행 준비: 가상환경(.venv) 을 만드는 중... (1~2분)
  %PY% -m venv .venv
  if exist ".venv\Scripts\python.exe" set "VENVPY=%CD%\.venv\Scripts\python.exe"
)
if not defined VENVPY echo [알림] 가상환경을 만들지 못해 컴퓨터에 설치된 Python 으로 진행합니다.

echo [2/3] 필요한 패키지 설치 확인 중 (flask, requests)...
if defined VENVPY (
  "%VENVPY%" -m pip install --quiet --disable-pip-version-check -r requirements.txt
) else (
  %PY% -m pip install --quiet --disable-pip-version-check -r requirements.txt
)
if errorlevel 1 (
  echo.
  echo [오류] 패키지 설치에 실패했습니다. 인터넷 연결을 확인하고 다시 실행해 주세요.
  echo.
  pause
  exit /b 1
)

echo.
echo [3/3] 서버를 시작합니다. 잠시 후 브라우저가 자동으로 열립니다.
echo.
echo  * PC 브라우저 주소 : http://127.0.0.1:%PORT%
echo  * 같은 와이파이의 폰 : 아래 "같은 와이파이 폰" 주소를 폰 크롬 주소창에 입력
echo    (PC와 폰이 같은 와이파이여야 합니다. Windows 방화벽 창이 뜨면 "허용" 클릭)
echo  * PC에서만 쓰려면 : 이 파일 대신 명령창에서  set HOST=127.0.0.1 ^&^& start_windows.bat
echo  * 이 창을 닫으면 서버가 꺼집니다. (종료: Ctrl+C 또는 창 닫기)
echo.
echo ==============================================================
echo.

set "OPEN_BROWSER=1"
if defined VENVPY (
  "%VENVPY%" app.py
) else (
  %PY% app.py
)

echo.
echo 서버가 종료되었습니다.
pause
