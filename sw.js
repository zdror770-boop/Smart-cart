// קל-סל — עדכון אוטומטי לכל המשתמשים
// כל שינוי עתידי באפליקציה: מעלים את מספר הגרסה כאן, וכל מי שהתקין
// את קל-סל למסך הבית מקבל את הגרסה החדשה בפתיחה הבאה, בלי לעשות כלום.
const VERSION = 'kal-sal-v12-2026-12-22';
const CACHE = VERSION;

self.addEventListener('install', (event) => {
  // הגרסה החדשה נכנסת לתוקף מיד, בלי לחכות לסגירת כל החלונות
  self.skipWaiting();
});

self.addEventListener('activate', (event) => {
  event.waitUntil((async () => {
    const keys = await caches.keys();
    await Promise.all(keys.filter((k) => k !== CACHE).map((k) => caches.delete(k)));
    await self.clients.claim();
  })());
});

self.addEventListener('fetch', (event) => {
  const req = event.request;
  if (req.method !== 'GET') return;
  const url = new URL(req.url);
  if (url.origin !== self.location.origin) return;

  const isPage = req.mode === 'navigate';
  const isData = url.pathname.endsWith('/data/products.json') || url.pathname.endsWith('manifest.json');

  if (isPage || isData) {
    // רשת קודם: תמיד מנסים להביא את הגרסה החדשה ביותר.
    // רק אם אין רשת — נופלים לעותק השמור.
    event.respondWith((async () => {
      try {
        const fresh = await fetch(req, { cache: 'no-store' });
        const cache = await caches.open(CACHE);
        cache.put(req, fresh.clone());
        return fresh;
      } catch (e) {
        const cached = await caches.match(req);
        if (cached) return cached;
        if (isPage) {
          const shell = await caches.match('index.html');
          if (shell) return shell;
        }
        throw e;
      }
    })());
    return;
  }

  // תמונות ונכסים: מהמטמון מיד, ומתעדכנים ברקע לפעם הבאה
  event.respondWith((async () => {
    const cache = await caches.open(CACHE);
    const cached = await cache.match(req);
    const network = fetch(req).then((res) => {
      if (res && res.status === 200) cache.put(req, res.clone());
      return res;
    }).catch(() => cached);
    return cached || network;
  })());
});
