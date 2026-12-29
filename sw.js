/* 와이코프 관제탑 Service Worker (PWA)
 * - 앱 셸(아이콘·매니페스트)만 가볍게 캐시합니다.
 * - /api/* 와 /healthz 는 항상 네트워크 직행(절대 캐시하지 않음) → 오래된 시세 표시 방지.
 * - 문서(/, index.html)도 항상 네트워크에서 새로 받습니다. 오프라인이면 저장된 옛 화면 대신 안내문만 보여 줍니다.
 */
const CACHE_NAME = 'wyckoff-pwa-shell-v1';
const SHELL = [
  './manifest.webmanifest',
  './icon-192.png',
  './icon-512.png',
  './icon-512-maskable.png',
  './apple-touch-icon.png'
];

self.addEventListener('install', (event) => {
  event.waitUntil(
    caches.open(CACHE_NAME)
      .then((cache) => cache.addAll(SHELL))
      .then(() => self.skipWaiting())
  );
});

self.addEventListener('activate', (event) => {
  event.waitUntil(
    caches.keys()
      .then((keys) => Promise.all(keys.filter((k) => k !== CACHE_NAME).map((k) => caches.delete(k))))
      .then(() => self.clients.claim())
  );
});

function isShellPath(pathname) {
  return SHELL.some((p) => new URL(p, self.location.href).pathname === pathname);
}

const OFFLINE_HTML =
  '<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">' +
  '<title>와이코프 관제탑 — 오프라인</title>' +
  '<body style="margin:0;background:#101114;color:#F4F5F7;font-family:system-ui,-apple-system,sans-serif;' +
  'display:grid;place-items:center;min-height:100vh;text-align:center;padding:24px;box-sizing:border-box">' +
  '<div><h2 style="margin:0 0 12px">와이코프 관제탑</h2>' +
  '<p style="margin:0;color:#B6BAC4;line-height:1.6">시세는 항상 최신이어야 해서<br>오프라인 저장본을 보여 주지 않습니다.<br><br>' +
  '인터넷(또는 같은 와이파이의 PC 서버)에 연결한 뒤 새로고침해 주세요.</p></div></body>';

self.addEventListener('fetch', (event) => {
  const req = event.request;
  if (req.method !== 'GET') return;

  const url = new URL(req.url);
  if (url.origin !== self.location.origin) return;

  // 1) 시세·국면 API, 헬스체크: 항상 네트워크 직행 (오래된 시세 금지)
  if (url.pathname.startsWith('/api/') || url.pathname === '/healthz') {
    event.respondWith(fetch(req, { cache: 'no-store' }));
    return;
  }

  // 2) 앱 셸 정적 에셋: 캐시 우선 (없으면 네트워크)
  if (isShellPath(url.pathname)) {
    event.respondWith(
      caches.match(req).then((hit) => hit || fetch(req))
    );
    return;
  }

  // 3) 그 외 문서(/, index.html 등): 항상 네트워크 → 실패 시 안내문만
  event.respondWith(
    fetch(req).catch(() => new Response(OFFLINE_HTML, {
      status: 503,
      headers: { 'Content-Type': 'text/html; charset=utf-8' }
    }))
  );
});
