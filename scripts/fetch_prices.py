#!/usr/bin/env python3
"""Fetch real prices from Israeli price-transparency feeds (same source as CHP).
Chains: Yesh Chesed Tiberias (Shufersal), Osher Ad Migdal HaEmek + Rami Levy Tiberias (Cerberus).
Writes data/prices.json. Stdlib only, for GitHub Actions."""
import gzip, http.client, json, re, shutil, subprocess, sys, tempfile, time, urllib.error, urllib.request, urllib.parse, http.cookiejar
from datetime import datetime, timezone
import xml.etree.ElementTree as ET

# product id -> (include tokens [all must appear], exclude tokens, target qty in g/ml/unit or None, per_kg)
RULES = {
 'p1': (['עגבנ'], ['רסק','שרי','מיובש','מיץ'], None, True),
 'p2': (['מלפפון'], ['חמוץ','כבוש'], None, True),
 'p3': (['בצל'], ['ירוק','מטוגן','אבקת','אדום'], None, True),
 'p4': (['תפוח אדמה'], ['ציפס','קפוא','כסביה','מיני'], None, True),
 'p5': (['גזר'], ['מיץ','גמדי'], None, True),
 'p6': (['פלפל חריף'], [], None, True),
 'p7': (['פטרוזיליה'], ['שורש'], None, False),
 'p8': (['ברוקולי'], ['מרק','צמד','מיני'], 800, False),
 'p11': (['חלב'], ['שוקו','חלבה','וניל','סויה','שקדים','מרוכז','בטעם','החדש','ריבת','סירופ','לחם','חלבון','תחליב','רחצה','קרם','גוף','שיער','סבון','מעדן','יוגורט','גבינה','קוטג','שמנת','דייסה','תחליף','אבקת','עוגה','שוקולד','קפה','דגני'], 1000, False),
 'p14': (['קוטג'], [], 250, False),
 'p15': (['גבינה לבנה'], [], 250, False),
 'p13': (['גבינה צהובה'], ['פרוסות'], 200, False),
 'p16': (['קצפת'], ['מוקצפת','תרסיס'], 250, False),
 'p17': (['יוגורט'], [], None, False),
 'p18b': (['נטורינה'], [], 200, False),
 'p12': (['ביצים','12'], ['שליו','פתיתי','אורגני'], None, False),
 'p20': (['חזה עוף'], ['שניצל','טחון'], None, True),
 'p19': (['נקניקיות עוף'], [], 400, False),
 'p21': (['כרעיים'], ['קפוא'], None, True),
 'p22': (['אמנון'], [], None, False),
 'p28': (['שמן קנולה'], ['תרסיס','טונה'], 1000, False),
 'p29': (['שמן זית'], ['לאבנה','למאור','זעתר','טונה','מארז','מזוכך'], 750, False),
 'p25': (['פסטה'], ['רוטב'], 500, False),
 'p27': (['פתיתים'], [], 500, False),
 'p26': (['אורז'], ['חטיף','פריכיות','פתיתים','אטריות','סושי','מקלוני','חומץ','יין'], 1000, False),
 'p24': (['טורטיה'], ['חטיפי','קריספי','ציפס','חמוץ'], None, False),
 'p34': (['קמח'], ['תופח','מצה','מלא','טורטי','פנה','פסטה','תפו','מצות','תערובת','שף'], 1000, False),
 'p30': (['סודה לשתייה'], [], None, False),
 'p35': (['רסק עגבניות'], ['ליקופן'], 250, False),
 'p36': (['טונה'], ['סלט','פילה','סטייק','אלבקור','לבנה','ממרח'], None, False),
 'p33': (['שעועית'], ['ירוקה','אפויה','מש','ברוטב','קפואה','מוקפאת','אדומה','שחורה'], 500, False),
 'p37': (['קורנפלקס'], [], 750, False),
 'p31': (['ממרח תמרים'], [], None, False),
 'p32': (['ממרח שוקולד'], ['לבן'], 500, False),
 'p38': (['נס קפה'], [], 200, False),
 'p39': (['טסטר'], [], 200, False),
 'p40': (['קפה טורקי'], [], 100, False),
 'p41': (['מים מינרל'], ['מוגז','טעם','לימון'], 1500, False),
 'p42': (['סודה'], ['לשתייה','לימון','לימ','בטעם','מארז','תפוח','נענע','פחית','רביעייה','פרשר','משקה','*'], 1500, False),
 'p43': (['שוקולד'], ['ממרח','אבקת','עלי','קרמל','וופל','גליליות','רול','במילוי','עוגי','מילקי','פודינג','אינסטנט','מעדן'], 100, False),
 'p44': (['במבה'], ['נוגט','מארז'], 200, False),
 'p45': (['ריצפז'], [], 2000, False),
 'p46': (['שמפו'], ['ילדים','ג\'ל','ומרך','ומרך','ליל'], 700, False),
 'p104': (['כוסברה'], ['שורש', 'טחונה', 'זרעי'], None, False),
 'p105': (['פטרוזיליה'], ['שורש'], None, False),
 'p106': (['כרובית'], ['טריה', 'טרי', 'מרק', 'לקט', 'מיני', 'בד"צ', 'בדצ', 'חטיפי', 'ויליגר'], 800, False),
 'p107': (['ברוקולי'], ['טרי', 'מרק', 'לקט', 'מיני', 'בד"צ', 'בדצ'], 800, False),
 'p48': (['תפוח'], ['אדמה', 'מיץ', 'חומץ', 'יבש', 'סיידר', 'אגס', 'מחית', 'בטעם', 'משקה', 'XL', 'רסק', 'עוגה'], None, True),
 'p49': (['בננה'], ['ציפס', 'יבש', 'מעדן', 'יוגורט', 'דניאלה', 'תות', 'חלב', 'משקה', 'בקבוק', 'מחית', 'תפוח', 'ספרינג', 'מנגו', 'מיץ', 'סוכריות', 'גומי'], None, True),
 'p50': (['לימון'], ['מיץ', 'סודה', 'תה', 'עוגה', 'חומץ', 'תרכיז', 'משקה'], None, True),
 'p51': (['אבוקדו'], ['שמן', 'ממרח', 'סלט'], None, True),
 'p52': (['חסה'], ['סלט'], None, False),
 'p53': (['כרוב'], ['כרובית', 'כבוש', 'מרשמלו', 'ורוד', 'דנונה', 'יווני', 'שוקו', 'ציפס', 'בגט', 'פיתה', 'סלט', 'ניצנים'], None, True),
 'p54': (['פלפל אדום'], ['חריף', 'קלוי', 'אבקת', 'טחון', 'מתוק'], None, True),
 'p55': (['שום'], ['אבקת', 'רוטב', 'ממרח', 'לחם', 'מלח', 'כתוש'], None, False),
 'p56': (['בטטה'], ['ציפס', 'קפוא'], None, True),
 'p57': (['ענבים'], ['מיץ', 'יין', 'צימוק'], None, True),
 'p58': (['שמנת מתוקה'], ['עוגה'], 250, False),
 'p59': (['גבינת שמנת'], [], 200, False),
 'p60': (['חמאה'], ['בוטנים', 'עוגי', 'קרואסון', 'שוקולד', 'נטורינה', 'מרגרינה', 'גוף', 'שיער', 'קרם', 'שפתיים', 'וופל', 'ממרח', 'בטעם', 'עלי', 'אשבול', 'דגן'], 100, False),
 'p61': (['שוקו'], ['שוקולית', 'אבקת', 'ממרח', 'עוגה', 'שוקולד', 'מעדן', 'גלידה', 'חטיף'], 1000, False),
 'p62': (['בולגרית'], ['סלט'], 250, False),
 'p63': (['אשל'], ['גבינה'], 200, False),
 'p64': (['לבן', '200'], ['שקד', 'מולר', 'פרוטאין', 'מולבן', 'יוגורט', 'גינגר', "ג'ינגר", 'כבוש', 'מרשמלו', 'ורוד', 'דנונה', 'יווני', 'שוקו', 'ציפס', 'בגט', 'פיתה', 'גבינה', 'יין', 'שוקולד', 'ממרח', 'סוכר', 'קמח', 'אורז', 'לחם', 'בצל', 'שום', 'חומץ', 'פלפל'], 200, False),
 'p65': (['מוצרלה'], ['פיצה'], 200, False),
 'p66': (['בשר טחון'], ['עוף', 'הודו', 'צמחי', 'טבעול', 'ביונד'], None, True),
 'p67': (['שניצל'], ['קפוא', 'תירס', 'צמחי', 'טבעול', 'פירורי'], None, True),
 'p68': (['עוף שלם'], ['קפוא', 'מרק', 'אבקת'], None, True),
 'p69': (['סלמון'], ['מעושן', 'ממרח', 'סלט', 'שימורים'], None, True),
 'p70': (['פסטרמה'], [], 200, False),
 'p71': (['הודו טחון'], ['קפוא', '1קג', 'גלאט'], 500, False),
 'p72': (['סוכר'], ['וניל', 'אבקת', 'חום', 'ממתיק', 'ללא', 'מופחת', 'דל', 'קפה', 'תה', 'מסטיק', 'סוכריות'], 1000, False),
 'p73': (['מלח'], ['לימון', 'שום', 'ים', 'הימלאיה', 'גס', 'תבלין', 'אמבט', 'כלים', 'מדיח', 'מיץ', 'עגבניות', 'צנצנת', 'מלפפון', 'מלפפונ', 'במלח'], 1000, False),
 'p74': (['שמרים'], ['בירה', 'תזונה', 'רוגלך', 'עוגה', 'עוגת', 'מאפה', 'בטעם', 'שוקולד', 'במילוי'], 500, False),
 'p75': (['אבקת אפיה'], [], None, False),
 'p76': (['קטשופ'], [], 750, False),
 'p77': (['מיונז'], ['סלט', 'טונה'], 500, False),
 'p78': (['חרדל'], ['גרגרי', 'אבקת'], 250, False),
 'p79': (['טחינה'], ['סלט', 'ממרח', 'חומוס', 'עוגי', 'גלידה'], 500, False),
 'p80': (['חומוס'], ['גרגרי', 'גרגירי', 'קמח', 'יבש', 'שימורים', 'סלט', 'חטיף', 'במבה'], 400, False),
 'p81': (['זיתים', 'ירוקים'], ['שמן', 'ממרח', 'סלט', 'מושחרים', 'גלעי'], 560, False),
 'p82': (['מלפפונ', 'חמוצ'], ['סלט', 'ביסלי', 'טעם', 'חטיף', 'ביתי'], 560, False),
 'p83': (['תירס'], ['קפוא', 'שניצל', 'קלח', 'פופקורן', 'קמח', 'שמן', 'חטיף', 'במבה'], 340, False),
 'p84': (['ציפס'], ['חטיף', 'תפוח', 'בטטה'], 1500, False),
 'p85': (['אפונה'], ['מרק', 'שימורים', 'יבשה', 'חטיף', 'לקט', 'גזר', 'יכין', 'גדולה'], 800, False),
 'p86': (['גלידה'], ['גביע', 'שלגון', 'ארטיק', 'עוגה', 'כלב'], 1000, False),
 'p87': (['בצק עלים'], [], 1000, False),
 'p88': (['מיץ תפוזים'], ['תרכיז', 'מארז'], 1500, False),
 'p89': (['קוקה קולה'], ['זירו', 'דיאט', 'פחית'], 1500, False),
 'p90': (['יין'], ['חומץ', 'בישול', 'רוטב', 'מיץ', 'ענבים', 'פתיחה', 'כוסות', 'קרליין', 'מרכך', 'שיער', 'כביסה'], 750, False),
 'p91': (['תה'], ['קר', 'ירוק', 'צמחים', 'לימון', 'נענע', 'פירות', 'משקה', 'בקבוק', 'מחית', 'תפוח', 'ספרינג', 'מנגו', 'מיץ', 'סוכריות', 'גומי', 'חליטה', 'פקק', 'פיוז', 'שוקו', 'אפרסק', 'יטבתה'], None, False),
 'p92': (['לימונדה'], ['אבקת', 'תרכיז', 'ורודה'], 1500, False),
 'p93': (['עוגיות'], ['גלידה', 'שוקולד', 'קרם', 'לכלב', 'תינוק'], 400, False),
 'p94': (['קרקר'], [], 250, False),
 'p95': (['שקדים'], ['חלב', 'קמח', 'ממרח', 'שמן', 'סבון', 'קרם', 'שמפו', 'מולבנים', 'טחונים', 'פרוסים', 'מולר', 'סהרוני', 'בוטנים', 'שוקולד', 'בלונדי', 'גרנולה', 'פיטנס'], 200, False),
 'p96': (['גרנולה'], ['דגני', 'יוגורט', 'עוגיות'], None, False),
 'p97': (['אבקת כביסה'], ['טבליות', 'קפסולות'], None, False),
 'p98': (['נוזל כלים'], ['מדיח'], 1000, False),
 'p100': (['נייר טואלט'], ['מגבוני', 'לח'], None, False),
 'p101': (['מגבונים'], ['אקונומיקה', 'רצפה', 'תינוק', 'לחים', 'ניקוי', 'משקפיים', 'להסרת', 'איפור'], None, False),
 'p102': (['סבון גוף'], ['ילדים', 'תינוק'], 750, False),
 'p103': (['משחת שיניים'], ['ילדים', 'מברשת', 'חשמלית'], 100, False),
 'p108': (['כפות'], ['כפיות','עץ','סכו"ם','סט'], None, False),
 'p109': (['כפיות'], ['כפות','עץ','סכו"ם','סט'], None, False),
 'p110': (['סמרטוטי','מטבח'], ['רצפה'], None, False),
 'p111': (['קופסאות','אחסון','עגול'], ['גדול'], None, False),
 'p112': (['כוסות'], ['חמה','קפה','יין','זכוכית','נייר'], None, False),
 'p113': (['כוסות','חמה'], [], None, False),
 'p114': (['מפיות'], ['שולחן','בד'], None, False),
 'p115': (['נייר כסף'], [], None, False),
 'p116': (['ניילון נצמד'], [], None, False),
 'p117': (['צלחות','גדולות'], ['עמוק'], None, False),
 'p118': (['צלחות','עמוק'], [], None, False),
 'p119': (['קופסאות','אחסון','מרובע'], [], None, False),
 'p120': (['קופסאות','אחסון','עגול','גדול'], [], None, False),
 'p121': (['שקיות אוכל'], ['זבל'], None, False),
 'p122': (['תבניות','אינגליש'], [], None, False),
 'p123': (['תבניות','מרובע'], ['אינגליש'], None, False),
 'p124': (['תבניות','עגול'], [], None, False),
 'p125': (['סמרטוט רצפה'], ['מטבח'], None, False),
 'p126': (['סקוץ'], [], None, False),
 'p127': (['שקיות זבל'], [], None, False),
 'p128': (['שוגי'], [], None, False),
 'p129': (['סוכר','דמררה'], [], None, False),
 'p130': (['תה ירוק','נענע'], ['קר','משקה','בקבוק'], None, False),
 'p131': (['בדין'], ['אבקת','ג\'ל כביסה'], None, False),
 'p132': (['קליר'], ['מגבונים','רצפה'], None, False),
 'p133': (['אקונומיקה','קצף'], ['מגבונים'], None, False),
}

def curl_fetch(url, jar=None, data=None, headers=None):
    # Cerberus truncates most urllib responses (IncompleteRead); curl is reliable.
    cmd = ['curl', '-sS', '--max-time', '120', '-A', 'Mozilla/5.0']
    if jar: cmd += ['-b', jar, '-c', jar]
    for k, v in (headers or {}).items():
        if k.lower() != 'user-agent': cmd += ['-H', f'{k}: {v}']
    if data is not None: cmd += ['--data-raw', data.decode()]
    cmd.append(url)
    r = subprocess.run(cmd, capture_output=True, timeout=180)
    if r.returncode != 0:
        raise RuntimeError(f'curl {r.returncode}: {r.stderr.decode()[:200]}')
    return r.stdout

def fetch(url, opener=None, data=None, headers=None):
    if shutil.which('curl'):
        return curl_fetch(url, opener.get('jar') if isinstance(opener, dict) else None, data, headers)
    last = None
    for attempt in range(6 if data is None else 1):  # never replay a POST (login/CSRF)
        try:
            req = urllib.request.Request(url, data=data, headers=headers or {'User-Agent':'Mozilla/5.0'})
            op = opener or urllib.request.build_opener()
            with op.open(req, timeout=60) as r:
                return r.read()
        except urllib.error.HTTPError:
            raise
        except (http.client.IncompleteRead, urllib.error.URLError, ConnectionError, TimeoutError) as e:
            last = e
            print('fetch retry', attempt + 1, url.split('?')[0], repr(e)[:80])
            time.sleep(2)
    raise last

def cerberus_files(user):
    cj = http.cookiejar.CookieJar()
    op = {'jar': tempfile.mktemp(prefix='cerberus-')} if shutil.which('curl') \
        else urllib.request.build_opener(urllib.request.HTTPCookieProcessor(cj))
    html = fetch('https://url.publishedprices.co.il/login', op).decode('utf-8','ignore')
    csrf = re.search(r'name="csrftoken" content="([^"]+)"', html).group(1)
    fetch('https://url.publishedprices.co.il/login/user', op,
          urllib.parse.urlencode({'username':user,'password':'','csrftoken':csrf,'rtu':''}).encode(),
          {'User-Agent':'Mozilla/5.0','Referer':'https://url.publishedprices.co.il/login'})
    html = fetch('https://url.publishedprices.co.il/file', op).decode('utf-8','ignore')
    csrf = re.search(r'name="csrftoken" content="([^"]+)"', html).group(1)
    body = urllib.parse.urlencode({'cd':'/','csrftoken':csrf,'sEcho':'1','iDisplayStart':'0','iDisplayLength':'4000','sSearch':''}).encode()
    listing = json.loads(fetch('https://url.publishedprices.co.il/file/json/dir', op, body,
                               {'User-Agent':'Mozilla/5.0','X-CSRFToken':csrf}))
    names = [x['fname'] for x in listing['aaData']]
    return op, names

def latest(names, prefix, store):
    cands = []
    for n in names:
        m = re.match(rf'{prefix}\d+-(\d+)-(\d+)-', n)
        if m and m.group(2).lstrip('0') == store.lstrip('0'):
            cands.append(n)
    return sorted(cands)[-1] if cands else None

def parse_items(raw):
    txt = gzip.decompress(raw).decode('utf-8-sig', 'ignore')
    root = ET.fromstring(txt)
    items = []
    for it in root.iter('Item'):
        g = lambda t: (it.findtext(t) or '').strip()
        try: price = float(g('ItemPrice'))
        except: continue
        items.append({'code':g('ItemCode'),'name':g('ItemName'),'price':price,
                      'unit_price':float(g('UnitOfMeasurePrice') or price),
                      'qty':float(g('Quantity') or 0),'unit':g('UnitQty') or g('UnitOfMeasure'),
                      'weighted':g('bIsWeighted')=='1'})
    return items

def parse_promos(raw):
    """Return {item_code: promo_price} from PromoFull."""
    txt = gzip.decompress(raw).decode('utf-8-sig', 'ignore')
    root = ET.fromstring(txt)
    promos = {}
    for promo in root.iter('Promotion'):
        for it in promo.iter('PromotionItem'):
            code = (it.findtext('ItemCode') or '').strip()
            try:
                price = float(it.findtext('DiscountedPrice') or 0)
                minq = float(it.findtext('MinQty') or 1)
            except: continue
            if code and price and minq <= 1:
                if code not in promos or price < promos[code]: promos[code] = price
    return promos

def qty_grams(it):
    q, u = it['qty'], it['unit'].strip()
    if q and ('ק"ג' in u or 'ק״ג' in u or u in ('קג','ליטר','ל','ליטרים')): return q*1000
    if q and q >= 20: return q  # grams / ml
    # qty field is often just "1 unit"; parse size from the name instead
    m = re.search(r'(\d+(?:\.\d+)?)\s*(ק"ג|ק״ג|קג|ליטר|גרם|גר|מ"ל|מל|ג\'|ל\b)', it['name'])
    if m:
        v, unit = float(m.group(1)), m.group(2)
        return v*1000 if unit in ('ק"ג','ק״ג','קג','ליטר','ל') else v
    return q if q and q >= 20 else 0

def match(items, rule, estimate):
    inc, exc, target, per_kg = rule
    best = None
    for it in items:
        name = it['name']
        if not all(t in name for t in inc): continue
        if any(t in name for t in exc): continue
        price = it['unit_price'] if (per_kg and it['weighted']) else it['price']
        if price <= 0: continue
        score = 0
        if per_kg and it['weighted']: score += 5
        if target:
            g = qty_grams(it)
            if g and abs(g-target)/target < 0.15: score += 6
            elif g and abs(g-target)/target < 0.6: score += 2
            else: score -= 4
        # sanity vs estimate
        if estimate and not (0.25*estimate <= price <= 3.5*estimate): score -= 8
        score -= len(name)/200.0
        if estimate: score -= min(price/estimate, 3) * 0.25
        if best is None or score > best[0]: best = (score, it, price)
    return best

def shufersal_file(cat, store):
    html = fetch(f'https://prices.shufersal.co.il/FileObject/UpdateCategory?catID={cat}&storeId={store}').decode('utf-8','ignore')
    m = re.search(r'href="([^"]*(?:PriceFull|PromoFull)[^"]*)"', html)
    if not m: return None, None
    url = m.group(1).replace('&amp;','&')
    if url.startswith('/'): url = 'https://prices.shufersal.co.il' + url
    return url, url.split('/')[-1].split('?')[0]

def fetch_store(key, info, cerb):
    src = info['source']
    if src['type'] == 'cerberus':
        op, names = cerb[src['user']]
        # per-thread cookie jar copy (curl jar is not concurrency-safe)
        if isinstance(op, dict) and op.get('jar'):
            import shutil as _sh
            jar2 = tempfile.mktemp(prefix='cerberus-')
            try: _sh.copy(op['jar'], jar2)
            except Exception: jar2 = op['jar']
            op = {'jar': jar2}
        pf = latest(names, 'PriceFull', src['store'])
        if not pf: raise RuntimeError(f"no PriceFull store {src['store']}")
        items = parse_items(fetch(f'https://url.publishedprices.co.il/file/d/{pf}', op))
        promos = {}
        pr = latest(names, 'PromoFull', src['store'])
        if pr:
            try: promos = parse_promos(fetch(f'https://url.publishedprices.co.il/file/d/{pr}', op))
            except Exception as e: print(key, 'promo err', e)
        return key, {'label': info['label'], 'file': pf, 'items': items, 'promos': promos}
    else:
        url, fname = shufersal_file(2, src['store'])
        if not url: raise RuntimeError(f"no shufersal file store {src['store']}")
        items = parse_items(fetch(url))
        promos = {}
        try:
            purl, _ = shufersal_file(4, src['store'])
            if purl: promos = parse_promos(fetch(purl))
        except Exception as e: print(key, 'promo err', e)
        return key, {'label': info['label'], 'file': fname, 'items': items, 'promos': promos}

def main():
    from concurrent.futures import ThreadPoolExecutor, as_completed
    products = json.load(open('data/products.json', encoding='utf-8'))['products']
    estimates = {p['id']: list(p['prices'].values())[0] for p in products}
    branches = json.load(open('data/branches.json', encoding='utf-8'))
    store_defs = branches['stores']
    cerb = {}
    for user in sorted({v['source']['user'] for v in store_defs.values() if v['source']['type'] == 'cerberus'}):
        for attempt in range(4):
            try:
                cerb[user] = cerberus_files(user); break
            except Exception as e:
                print(user, 'listing attempt', attempt + 1, 'FAILED', repr(e)[:120]); time.sleep(3)
    chains = {}
    with ThreadPoolExecutor(max_workers=8) as ex:
        futs = {ex.submit(fetch_store, k, v, cerb): k for k, v in store_defs.items()
                if v['source']['type'] == 'shufersal' or v['source'].get('user') in cerb}
        for fut in as_completed(futs):
            k = futs[fut]
            try:
                key, ch = fut.result(); chains[key] = ch
                print(key, ch['file'], len(ch['items']), 'promos', len(ch['promos']), flush=True)
            except Exception as e:
                print(k, 'FAILED', repr(e)[:140], flush=True)
    try: prev = json.load(open('data/prices.json', encoding='utf-8'))
    except Exception: prev = {'stores': {}, 'prices': {}}
    missing = [k for k in store_defs if k not in chains]
    if not chains:
        print('ABORT: nothing fetched; keeping previous prices.json'); sys.exit(1)
    for k in missing: print('CARRY OVER previous', k)
    stores = {k: {'label': v['label'], 'file': v['file']} for k, v in chains.items()}
    for k in missing:
        if k in prev.get('stores', {}): stores[k] = prev['stores'][k]
    out = {'updated': datetime.now(timezone.utc).strftime('%Y-%m-%d'),
           'source': 'קבצי שקיפות מחירים של הרשתות (אותו מקור כמו CHP)',
           'stores': stores, 'prices': {}}
    # candidate cache per store: first include-token -> items containing it
    cand = {}
    for key, ch in chains.items():
        by_token = {}
        for rule in RULES.values():
            tok = rule[0][0]
            if tok not in by_token:
                by_token[tok] = [it for it in ch['items'] if tok in it['name']]
        cand[key] = by_token
    for pid, rule in RULES.items():
        entry = {}
        for key, ch in chains.items():
            best = match(cand[key][rule[0][0]], rule, estimates.get(pid))
            if best and best[0] > -2:
                _, it, price = best
                e = {'price': round(price, 2), 'name': it['name'], 'code': it['code']}
                pp = ch['promos'].get(it['code'])
                if pp and 0.45 * price <= pp < price: e['promo'] = round(pp, 2)
                entry[key] = e
        for k in missing:
            if k in prev.get('prices', {}).get(pid, {}):
                entry[k] = prev['prices'][pid][k]
        if entry: out['prices'][pid] = entry
    json.dump(out, open('data/prices.json', 'w', encoding='utf-8'), ensure_ascii=False, indent=1)
    print('stores fetched', len(chains), '/', len(store_defs), 'matched products', len(out['prices']), '/', len(RULES))
    for k in sorted(chains):
        n = sum(1 for e in out['prices'].values() if k in e)
        print('coverage', k, n)

if __name__ == '__main__':
    main()
