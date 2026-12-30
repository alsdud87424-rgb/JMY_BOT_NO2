# 와이코프 관제탑 — 기술 문서 (PWA 패키지)

> 쉬운 설치 안내는 `README_설치방법.md` 를 보세요. 이 문서는 원래 미니앱의 계산 규칙과 구조를 설명합니다.

바이낸스 USDT-M 선물 / 바이비트 Linear 선물의 **1시간 · 4시간 · 일봉 · 주봉** 캔들에
와이코프 4국면(축적·상승·분산·하락)과 7개 신호(`SC?`, `BC?`, `EX↑`, `EX↓`, `BASE`, `▲UP`, `▼DN`)를
표시하는 미니앱입니다. 상위 24종목을 스캔하는 관제탑(스캐너)이 함께 들어 있습니다.

**v1.1 추가 — 5대 보조지표 통합**: 차트 뷰에 `15분` 주기를 추가하고, 온/오프 토글 칩 바(`와이코프` · `S/R` · `MSB/OB` · `WaveTrend` · `UT Bot` · `UT HA` · `Killzones`)와 **WaveTrend 보조창**(시간축 동기화)을 넣었습니다. 토글 상태는 `localStorage`(`ind_*`)에 저장되고, 기존 4국면 배경·7개 신호는 기본 ON 입니다. 국면 배지·스캐너는 기존 1H/4H/1D/1W 4주기를 유지합니다(15분 차트에서 스캐너는 1시간봉 기준).

**v1.2 추가 — 타임프레임 전환 속도 최적화**: 프론트엔드에 타임프레임별 메모리 캐시(`chartCache`·`scanCache`), `AbortController` 요청 취소, 나머지 타임프레임 순차 백그라운드 프리페치(250ms 간격)를 넣었습니다. 캐시가 있으면 전환이 즉시(0ms) 렌더되고, 오래됐으면 화면을 유지한 채 백그라운드에서 갱신합니다. `loadScanner()`는 `loadChart()` 완료 뒤에만 호출해 Render 무료 CPU 경합을 없앴습니다. 백엔드는 주기별 차트 캐시(`15m 20s · 1h 45s · 4h 90s · 1d 180s · 1w 300s`), 스캔·국면 캐시 90초, 스캐너 워커 4개, `/api/*` JSON 2KB 이상 gzip 압축(`Content-Encoding: gzip`, `Vary: Accept-Encoding`)을 적용했습니다.

### 5대 지표 계산 규칙 (외부 CDN 0 · 모두 확정 마감봉 기준, 리페인팅 없음)
1. **S/R Breaks** (LuxAlgo Support and Resistance Levels with Breaks) — 좌우 피벗(`left/right`: 15m 10, 1h·4h 15, 1d 12, 1w 8) 고점/저점을 `i+right` 봉 마감에 확정해 그 시점부터 수평선(R 빨강·S 초록)을 연장. Volume Oscillator `(EMA5−EMA10)/EMA10×100` 이 ±20%를 넘는 상태에서 종가가 선을 교차하면 `B` 마커(상향 초록·하향 빨강). 깨진 선은 점선. 한쪽 최대 8개 활성.
2. **MSB / OB** (EmreKb Market Structure Break & Order Block) — 확정 스윙 피벗(15m·1h·4h 5봉, 1d 4봉, 1w 3봉)을 종가로 돌파하면 `MSB↑/↓`. 돌파 직전 마지막 반대 캔들(최대 15봉 내)의 고·저가가 `Bu-OB`/`Be-OB` 박스로 연장(최대 30봉). OB가 반대로 깨지면 `BB↓`(실패한 상승 OB)/`BB↑`(실패한 하락 OB) 브레이커로 뒤집혀 최대 60봉 연장. 동시 유지 박스 5개.
3. **WaveTrend** (LazyBear) — `hlc3=(H+L+C)/3`, `esa=EMA(hlc3,10)`, `d=EMA(|hlc3−esa|,10)`, `ci=(hlc3−esa)/(0.015d)`, `wt1=EMA(ci,21)`, `wt2=SMA(wt1,4)`. 보조창에 wt1/wt2 라인, `wt1−wt2` 히스토그램, ±53/±60 밴드, 교차 원(큰 원은 ±53 극단 구간 교차).
4. **UT Bot** (QuantNomad UT Bot Alerts) — `ATR(10)×1.0` 트레일링 스톱, 종가가 스톱을 넘어 방향이 바뀌면 `BUY`/`SELL`. `UT HA` 토글 ON이면 하이킨아시 종가 `(O+H+L+C)/4` 기준으로 계산.
5. **ICT Killzones** (LuxAlgo) — `zoneinfo` `America/New_York` 기준 아시아 20:00–24:00, 런던 02:00–05:00, 뉴욕 오전 08:30–11:00, 뉴욕 오후 13:30–16:00 세션 배경 박스 + 세션 고/저 수평 연장선(다음 같은 세션 시작까지). 서머타임 자동. 봉을 세션과 가장 많이 겹치는 세션에 배정. **15m·1h·4h에서만 표시**하고 일봉·주봉에서는 "의미 없음" 안내 배지를 띄웁니다.
- API `/api/chart` 응답의 `indicators` 필드에 `sr` · `msb` · `wt` · `ut` · `ict` 가 들어가고, 인덱스는 보이는 구간 기준 상대 인덱스입니다.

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
- 리페인팅 없음: 신호 4개 주기 + 국면 4개 주기 + 5대 지표 5개 주기 (전체 시계열 vs 앞부분 절단 비교)
- 5대 지표 유한값(NaN/Inf 없음), ICT 서머타임(EST −5 / EDT −4), 15m 차트 응답
- `/api/load` · `/api/symbols` · `/api/chart` · `/api/scanner` · `/api/phases` 응답 크기(<150KB)와 시간

단위 테스트(저장소 밖 워크스페이스 파일):
```bash
python3 ../wyckoff_indicator_tests.py        # 합성 데이터
REAL=1 python3 ../wyckoff_indicator_tests.py # 바이낸스 실데이터 절단 테스트 포함
```

## 동작 규칙
- **모든 계산은 확정 마감봉 기준** — 마지막(진행 중) 봉은 신호 계산에서 제외, 미래 봉 참조 없음(리페인팅 0%).
- **각 주기 독립 계산** — 1h·4h·1d·1w 각각 그 주기의 봉만으로 국면과 신호를 계산합니다. 주기끼리 국면이 달라도 정상입니다.
- 국면 판정은 히스테리시스(2봉 연속 같은 판정) 적용, 봉 `i` 의 배경색은 `i-1` 봉 마감 시점에 확정된 국면.
- `+5/+10/+20봉` 통계는 신호 종가 → N봉 뒤 종가(상승 신호 +, 하락 신호 − 방향 환산), 표본이 없으면 `–`.
- 바이비트 API(`api.bybit.com`)가 서버 지역에서 403 차단이면 안내 배너를 띄우고 바이낸스 데이터로 자동 폴백합니다.
- 심볼 목록 6시간 캐시, 스캔·국면 90초 캐시, 차트 주기별 캐시(`15m 20s · 1h 45s · 4h 90s · 1d 180s · 1w 300s`) (`data/` 폴더, 또는 미니앱 런타임의 `DATA_DIR`).
