// 코인 급등 레이더 PWA 서비스워커
const VERSION = 'v1';
const CACHE = `coin-radar-${VERSION}`;
const SHELL = ['/', '/manifest.json', '/icon-192.png', '/icon-512.png'];

self.addEventListener('install', (event) => {
  event.waitUntil(
    caches
      .open(CACHE)
      .then((cache) => cache.addAll(SHELL))
      .then(() => self.skipWaiting())
  );
});

self.addEventListener('activate', (event) => {
  event.waitUntil(
    caches
      .keys()
      .then((keys) =>
        Promise.all(
          keys
            .filter((key) => key.startsWith('coin-radar-') && key !== CACHE)
            .map((key) => caches.delete(key))
        )
      )
      .then(() => self.clients.claim())
  );
});

self.addEventListener('fetch', (event) => {
  const request = event.request;
  if (request.method !== 'GET') return;

  const url = new URL(request.url);
  if (url.origin !== self.location.origin) return;

  // 시세 API는 캐시하지 않고 항상 네트워크에서 최신 값을 받는다.
  if (url.pathname.startsWith('/api/')) return;

  // 페이지 이동은 네트워크 우선, 오프라인일 때만 캐시된 셸로 폴백
  if (request.mode === 'navigate') {
    event.respondWith(
      fetch(request)
        .then((res) => {
          const copy = res.clone();
          caches
            .open(CACHE)
            .then((cache) => cache.put('/', copy))
            .catch(() => {});
          return res;
        })
        .catch(() => caches.match('/'))
    );
    return;
  }

  // 정적 자산(아이콘·매니페스트)은 캐시 우선
  event.respondWith(
    caches.match(request).then((cached) => {
      if (cached) return cached;
      return fetch(request).then((res) => {
        if (res && res.ok) {
          const copy = res.clone();
          caches
            .open(CACHE)
            .then((cache) => cache.put(request, copy))
            .catch(() => {});
        }
        return res;
      });
    })
  );
});
