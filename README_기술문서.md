# 와이코프 관제탑 — 기술 문서 (PWA 패키지)

> 쉬운 설치 안내는 `README_설치방법.md` 를 보세요. 이 문서는 원래 미니앱의 계산 규칙과 구조를 설명합니다.

바이낸스 USDT-M 선물 / 바이비트 Linear 선물의 **1시간 · 4시간 · 일봉 · 주봉** 캔들에
와이코프 4국면(축적·상승·분산·하락)과 7개 신호(`SC?`, `BC?`, `EX↑`, `EX↓`, `BASE`, `▲UP`, `▼DN`)를
표시하는 미니앱입니다. 상위 24종목을 스캔하는 관제탑(스캐너)이 함께 들어 있습니다.

## 구성 (PWA 패키지)
- `index.html` — 화면 전체 (단일 파일, 외부 CDN·폰트·이미지 없음, 라이트/다크 자동, PWA 메타 포함)
- `app.py` — Flask 백엔드 (`/api/load`, `/api/chart`, `/api/scanner`, `/api/symbols`, `/api/phases` + `/healthz`, PWA 정적 라우트)
- `manifest.webmanifest`, `sw.js`, `icon-192.png`, `icon-512.png`, `icon-512-maskable.png`, `apple-touch-icon.png` — PWA 에셋
- `start_windows.bat`, `start_mac_linux.sh`, `Dockerfile`, `render.yaml` — 실행·배포
- 의존성: Python 표준 라이브러리 + `flask`, `requests` 뿐

## 로컬에서 단독 실행 (PC 브라우저 / PWA)
```bash
cd wyckoff_control_tower_pwa
python3 app.py            # → http://127.0.0.1:8000  (PORT=8080 HOST=127.0.0.1 python3 app.py)
```
브라우저에서 `http://127.0.0.1:8000` 을 열면 미니앱과 같은 화면이 그대로 뜹니다.
- 서버가 `/` 요청 때 `index.html` 에 `window.initialData` 를 주입해 줍니다.
- PWA: `manifest.webmanifest` 는 `display: standalone`, `start_url: /`. `sw.js` 는 아이콘·매니페스트 셸만 캐시하고 `/api/*`·문서는 항상 네트워크(오래된 시세 방지). 서비스워커는 HTTPS/localhost 에서만 등록됩니다.
- 바이낸스는 `www.binance.com/fapi/v1` 미러 우선 → 실패 시 `fapi.binance.com` 예비. 바이비트는 직접 호출 가능하며 차단(403/451) 시 바이낸스로 자동 폴백.

## 자체 검증
```bash
python3 app.py --selftest
```
- 리페인팅 없음: 신호 4개 주기 + 국면 4개 주기 (전체 시계열 vs 앞부분 절단 비교)
- `/api/load` · `/api/symbols` · `/api/chart` · `/api/scanner` · `/api/phases` 응답 크기(<150KB)와 시간

## 동작 규칙
- **모든 계산은 확정 마감봉 기준** — 마지막(진행 중) 봉은 신호 계산에서 제외, 미래 봉 참조 없음(리페인팅 0%).
- **각 주기 독립 계산** — 1h·4h·1d·1w 각각 그 주기의 봉만으로 국면과 신호를 계산합니다. 주기끼리 국면이 달라도 정상입니다.
- 국면 판정은 히스테리시스(2봉 연속 같은 판정) 적용, 봉 `i` 의 배경색은 `i-1` 봉 마감 시점에 확정된 국면.
- `+5/+10/+20봉` 통계는 신호 종가 → N봉 뒤 종가(상승 신호 +, 하락 신호 − 방향 환산), 표본이 없으면 `–`.
- 바이비트 API(`api.bybit.com`)가 서버 지역에서 403 차단이면 안내 배너를 띄우고 바이낸스 데이터로 자동 폴백합니다.
- 심볼 목록 6시간 캐시, 스캔 40초 캐시, 차트 15초 캐시 (`data/` 폴더, 또는 미니앱 런타임의 `DATA_DIR`).
