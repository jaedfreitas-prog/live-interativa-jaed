// Service worker do InterLive (PWA)
// Rede primeiro de verdade: index/navegação nunca vem de cache velho.
// Cache só guarda ícones (reserva offline). /tts e WebSocket nunca são cacheados.
const CACHE = 'interlive-v16';
const ASSETS = ['/icons/icon-192.png', '/icons/icon-512.png', '/icons/apple-touch-icon.png'];

self.addEventListener('install', e => {
  e.waitUntil(caches.open(CACHE).then(c => c.addAll(ASSETS)).then(() => self.skipWaiting()));
});

self.addEventListener('activate', e => {
  e.waitUntil(
    caches.keys()
      .then(keys => Promise.all(keys.filter(k => k !== CACHE).map(k => caches.delete(k))))
      .then(() => self.clients.claim())
  );
});

self.addEventListener('fetch', e => {
  const url = new URL(e.request.url);
  // Nunca interceptar: voz do Mestre, conexão TikTok e qualquer coisa fora do GET
  if (e.request.method !== 'GET' || url.pathname.startsWith('/tts') || url.pathname.startsWith('/connect')) return;
  const isPage = e.request.mode === 'navigate' || url.pathname === '/' || url.pathname.endsWith('.html') || url.pathname.endsWith('sw.js') || url.pathname.endsWith('.webmanifest');
  if (isPage) {
    // Página, SW e manifest: sempre da rede, sem cache (nunca servir versão velha)
    e.respondWith(fetch(e.request, { cache: 'no-store' }));
    return;
  }
  e.respondWith(
    fetch(e.request)
      .then(res => {
        if (res.ok && url.origin === self.location.origin) {
          const copy = res.clone();
          caches.open(CACHE).then(c => c.put(e.request, copy));
        }
        return res;
      })
      .catch(() => caches.match(e.request))
  );
});
