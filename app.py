"""
brave_leads.py - Brave search -> websites -> contact pages -> emails   (all in one)

Just run it and answer the questions:
        python brave_leads.py

Needs only:   pip install requests
Optional:     pip install curl_cffi      (lets blocked sites like GoDaddy/Bluehost load; the script offers to install it)

How it works, per website (all websites run in parallel):
  1. open the homepage - its own menu/footer links usually reveal the contact page
  2. if not: try common paths (/contact, /contact-us ...), then read the sitemaps
  3. read the contact page(s) + homepage + about / support / privacy pages IN ONE PARALLEL ROUND
     (every request is limited by the site's time budget, so a slow site can never hang the run
     and whatever was already found is kept)

Power users can skip the questions:
        python brave_leads.py --keyword "web hosting" --keyword "vps hosting" --suffixes "contact" --pages 5
"""
import argparse, csv, html, json, os, re, subprocess, sys, threading, time, zlib
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlparse, urldefrag, urljoin, unquote

import requests
import requests.exceptions as rex
from requests.adapters import HTTPAdapter
from urllib3.exceptions import ReadTimeoutError

BRAVE_API_URL = "https://api.search.brave.com/res/v1/web/search"
RESULTS_PER_PAGE = 20            # Brave max
MAX_PAGES = 10                   # Brave max offset is 9
OUTPUT_DIR = Path(__file__).resolve().parent
SETTINGS_FILE = OUTPUT_DIR / "brave_leads_settings.json"

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")
CURL = "curl.exe" if sys.platform.startswith("win") else "curl"
CURL_OK = True

# ---- site filters (edit freely) ----
SOCIAL_DOMAINS = {
    "facebook.com", "instagram.com", "linkedin.com", "twitter.com", "x.com", "youtube.com",
    "tiktok.com", "pinterest.com", "reddit.com", "threads.net", "snapchat.com",
    # directories / aggregators / marketplaces (not the businesses themselves)
    "wikipedia.org", "yelp.com", "trustpilot.com", "quora.com", "medium.com", "bbb.org",
    "glassdoor.com", "indeed.com", "crunchbase.com", "yellowpages.com", "mapquest.com",
    "tripadvisor.com", "g2.com", "capterra.com", "clutch.co", "amazon.com", "ebay.com",
    "wikihow.com", "google.com", "github.com",
    # media / forums / press (no useful business contact)
    "forbes.com", "cnet.com", "techradar.com", "thenextweb.com", "prnewswire.com", "dev.to",
    "vocal.media", "cybernews.com", "blackhatworld.com", "lowendtalk.com", "namepros.com",
    "zdnet.com", "gizmodo.com", "pcmag.com", "hubpages.com",
}
BLOCKED_LABELS = {"edu", "gov", "mil", "int", "ac", "gob", "gouv", "gub", "govt"}
STATIC = re.compile(r"\.(pdf|jpe?g|png|gif|webp|svg|ico|css|js|zip|mp4|mp3)(\?.*)?$", re.I)

session = requests.Session()
session.headers.update({
    "User-Agent": UA,
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
})
session.max_redirects = 5
for _scheme in ("http://", "https://"):
    session.mount(_scheme, HTTPAdapter(pool_connections=200, pool_maxsize=200))

_tl = threading.local()          # remembers WHY the last request in this thread failed

_sem = threading.BoundedSemaphore(64)     # global cap on simultaneous HTTP requests (prevents connection storms)
STATS = Counter()                          # outcome of every request, for the network health summary
_stat_lock = threading.Lock()


def set_conns(n):
    global _sem
    _sem = threading.BoundedSemaphore(max(4, n))


def _count(why):
    with _stat_lock:
        STATS[why] += 1


# =====================================================================
# URL helpers
# =====================================================================

def normalize_url(url):
    if not url:
        return None
    url = str(url).strip()
    if not url.startswith(("http://", "https://")):
        url = "https://" + url
    try:
        p = urlparse(url)
        if p.scheme not in ("http", "https") or not p.hostname or p.username or p.password:
            return None
        return urldefrag(url)[0].rstrip("/")
    except Exception:
        return None


def get_domain(url):
    try:
        h = urlparse(url).hostname
    except Exception:
        return ""
    return h.lower().removeprefix("www.") if h else ""


_SLD = {"co", "com", "org", "net", "ac", "gov", "edu", "or", "ne", "go", "gob"}


def root_domain(host):
    l = host.lower().removeprefix("www.").split(".")
    if len(l) >= 3 and len(l[-1]) == 2 and l[-2] in _SLD:
        return ".".join(l[-3:])
    return ".".join(l[-2:])


def is_excluded(url):
    d = get_domain(url)
    if not d or any(l in BLOCKED_LABELS for l in d.split(".")):
        return True
    return any(d == s or d.endswith("." + s) for s in SOCIAL_DOMAINS)


# =====================================================================
# HTTP (requests first; curl_cffi / curl fallback for blocked pages)
# =====================================================================

MAYBE_BLOCKED = {403, 406, 429, 503, 520, 521, 522, 523, 524, 525, 526, 999}

try:                                   # optional:  pip install curl_cffi
    from curl_cffi import requests as creq
except Exception:
    creq = None


class Budget:
    """Wall-clock allowance for ONE website. Every request shrinks its timeouts to what is left."""
    def __init__(self, secs):
        self.end = time.time() + secs
        self.cut = False       # something was skipped because time ran out
        self.slow = 0          # requests that timed out (slow server)

    def left(self):
        return self.end - time.time()


def cffi_get(url, max_bytes, left=15):
    for imp in ("chrome", "chrome120"):
        try:
            r = creq.get(url, impersonate=imp, timeout=max(2, min(15, left)), allow_redirects=True)
            return (str(r.url), r.content[:max_bytes]) if r.status_code == 200 else None
        except Exception as e:
            if "impersonat" in str(e).lower():       # alias not known by this version -> try the next
                continue
            return None                              # timeout etc: don't pay twice
    return None


def curl_get(url, max_bytes, left=15):
    global CURL_OK
    cmd = [CURL, "-sSL", "--compressed", "--max-time", str(int(max(3, min(15, left)))),
           "--connect-timeout", "6", "--max-redirs", "5", "--proto", "=http,https",
           "--proto-redir", "=http,https", "-A", UA,
           "-H", "Accept: text/html,application/xhtml+xml,*/*;q=0.8",
           "-H", "Accept-Language: en-US,en;q=0.9",
           "-w", "\n__CURL__%{http_code}|%{url_effective}", url]
    try:
        r = subprocess.run(cmd, capture_output=True, timeout=max(5, min(20, left + 3)))
    except FileNotFoundError:
        CURL_OK = False
        return None
    except subprocess.TimeoutExpired:
        return None
    body, _, tail = r.stdout.rpartition(b"\n__CURL__")
    code, _, final = tail.decode("utf-8", "replace").partition("|")
    if code.strip() != "200":
        return None
    return (final.strip() or url), body[:max_bytes]


def http_get(url, timeout=(4, 10), max_bytes=3 * 1024 * 1024, total=20, curl_fallback=False, budget=None):
    """-> (final_url, bytes) on HTTP 200, else None.  _tl.why = ok|timeout|blocked|http|error|budget"""
    sem = _sem
    _tl.why = "error"
    status, retry = 0, False
    with sem:                                    # at most N requests in flight across ALL websites
        if budget:
            left = budget.left()
            if left < 1.5:
                budget.cut = True
                _tl.why = "budget"
                return None
            timeout = (min(timeout[0], left), min(timeout[1], left))
            total = min(total, left)
        t_end = time.time() + total
        try:
            with session.get(url, timeout=timeout, stream=True, allow_redirects=True) as r:
                status = r.status_code
                if status == 200:
                    buf = bytearray()
                    for chunk in r.raw.stream(8192, decode_content=True):
                        buf += chunk
                        if len(buf) >= max_bytes or time.time() > t_end:
                            break
                    _tl.why = "ok"
                    _count("ok")
                    return r.url, bytes(buf)
        except (rex.Timeout, ReadTimeoutError):
            _tl.why = "timeout"
            _count("timeout")
            if budget:
                budget.slow += 1
            return None
        except (rex.SSLError, rex.ConnectionError, rex.ChunkedEncodingError):
            retry = True
        except Exception:
            _count("error")
            return None
    why = "blocked" if status in MAYBE_BLOCKED else ("http" if status else "error")
    _tl.why = why
    if curl_fallback and (retry or status in MAYBE_BLOCKED):
        left2 = budget.left() if budget else 15
        if left2 >= 3:
            with sem:
                res = cffi_get(url, max_bytes, left2) if creq else (curl_get(url, max_bytes, left2) if CURL_OK else None)
            if res:
                _tl.why = "ok"
                _count("ok")
                return res
    _count(why)
    return None


def get_page(url, fb=True, bud=None):
    """-> (final_url, html_text) or None"""
    r = http_get(url, total=15, curl_fallback=fb, budget=bud)
    if not r:
        return None
    final, data = r
    if data[:4] == b"%PDF" or b"\x00" in data[:512]:
        _tl.why = "http"
        return None
    return final, data.decode("utf-8", "replace")


def fetch_many(items, bud=None):
    """items = [(url, use_fallback)] -> [(url, page_or_None)]"""
    if not items:
        return []
    with ThreadPoolExecutor(min(4, len(items))) as ex:
        return list(zip([u for u, _ in items], ex.map(lambda it: get_page(it[0], it[1], bud), items)))


# =====================================================================
# Brave search
# =====================================================================

def brave_search(api_key, query, offset, country, lang, retries=3):
    for attempt in range(retries):
        try:
            r = requests.get(
                BRAVE_API_URL,
                headers={"Accept": "application/json", "X-Subscription-Token": api_key},
                params={"q": query, "count": RESULTS_PER_PAGE, "offset": offset,
                        "country": country, "search_lang": lang, "safesearch": "moderate",
                        "spellcheck": "true", "result_filter": "web"},
                timeout=25)
        except Exception as e:
            print(f"[!] Brave error: {e}")
            time.sleep(2)
            continue
        if r.status_code == 429:                       # rate limited -> back off and retry
            time.sleep(2 * (attempt + 1))
            continue
        if r.status_code in (401, 403):
            sys.exit(f"[!] Brave rejected the API key (HTTP {r.status_code}): {r.text[:200]}")
        if r.status_code != 200:
            print(f"[!] Brave HTTP {r.status_code}: {r.text[:200]}")
            return None
        return r.json().get("web", {}).get("results", [])
    return None


def collect_serp(api_key, queries, pages, delay, country, lang):
    """queries = [(keyword, query_text)] -> ([(host, serp_url)], {host: keyword})"""
    sites, seen, kw_of = [], set(), {}
    for kw, q in queries:
        dry = 0
        for page in range(pages):
            results = brave_search(api_key, q, page, country, lang)
            time.sleep(delay)
            if not results:
                print(f"[*] '{q}' page {page + 1}: no more results")
                break
            new = 0
            for res in results:
                url = normalize_url(res.get("url"))
                if not url or is_excluded(url):
                    continue
                host = get_domain(url)
                if host not in seen:
                    seen.add(host)
                    sites.append((host, url))
                    kw_of[host] = kw
                    new += 1
            print(f"[*] '{q}' page {page + 1}/{pages}: {len(results)} results, {new} new sites")
            dry = dry + 1 if new == 0 else 0
            if dry >= 2:
                print(f"[*] '{q}': 2 pages without new sites, stopping this search")
                break
    return sites, kw_of


# =====================================================================
# Sitemaps
# =====================================================================

LOC = re.compile(rb"<loc>\s*(?:<!\[CDATA\[)?\s*(.*?)\s*(?:\]\]>)?\s*</loc>", re.I | re.S)
SKIP_CHILD = re.compile(
    r"post|product|blog|news|article|image|video|attachment|categor|author|portfolio|event|job|"
    r"listing|review|forum|thread|member|profile|course|recipe|testimonial|(?<![a-z])tags?(?![a-z])",
    re.I)
PAGE_CHILD = re.compile(r"page|static|main|misc|general", re.I)
DEFAULT_MAPS = ["/sitemap.xml", "/sitemap_index.xml", "/wp-sitemap.xml", "/sitemap-index.xml",
                "/page-sitemap.xml", "/sitemap-pages.xml"]


def parse_sitemap(url, budget=None):
    """-> (child_sitemaps, page_urls)"""
    r = http_get(url, timeout=(4, 10), max_bytes=15 * 1024 * 1024, total=25, budget=budget)
    if not r:
        return [], []
    data = r[1]
    if data[:2] == b"\x1f\x8b":
        try:
            data = zlib.decompressobj(31).decompress(data)
        except Exception:
            return [], []
    locs = [m.decode("utf-8", "replace").replace("&amp;", "&") for m in LOC.findall(data)]
    if b"<sitemapindex" in data[:5000].lower():
        return locs, []
    if not locs and data.lstrip()[:4] == b"http":       # plain-text sitemap
        return [], [l.strip() for l in data.decode("utf-8", "replace").splitlines()
                    if l.startswith("http")]
    return [], locs


def prioritize(children):
    """Skip post/product/image sitemaps, put 'page' sitemaps first."""
    base = lambda c: urlparse(c).path.rsplit("/", 1)[-1]
    keep = [c for c in children if not SKIP_CHILD.search(base(c))] or children[:10]
    return sorted(keep, key=lambda c: 0 if PAGE_CHILD.search(base(c)) else 1)


def has_contact(urls):
    for u in urls:
        c = classify(u)
        if c and c[0] == 1:
            return True
    return False


def crawl_sitemaps(starts, deadline, full, bud=None):
    seen, pages = set(), []
    frontier = list(starts if full else prioritize(list(starts)))
    step = 10 ** 9 if full else 6                 # lean mode: 6 sitemaps at a time, page-sitemaps first
    with ThreadPoolExecutor(6) as ex:
        while frontier and not (deadline and time.time() > deadline):
            batch = []
            while frontier and len(batch) < step:
                u = frontier.pop(0)
                if u not in seen:
                    seen.add(u)
                    batch.append(u)
            new = []
            for children, urls in ex.map(lambda u: parse_sitemap(u, bud), batch):
                frontier += children if full else prioritize(children)
                new += urls
            pages += new
            if not full and has_contact(new):     # found what we need, don't read the rest
                break
    return pages


def site_sitemap_urls(root, host, secs, full, bud=None):
    deadline = time.time() + secs if secs else None
    robots = http_get(root + "/robots.txt", timeout=(4, 6), max_bytes=500_000, total=8, budget=bud)
    listed = re.findall(r"(?im)^sitemap:\s*(\S+)",
                        robots[1].decode("utf-8", "replace")) if robots else []
    pages = crawl_sitemaps(listed or [root + p for p in DEFAULT_MAPS[:2]], deadline, full, bud)
    if not pages and not (deadline and time.time() > deadline):
        pages = crawl_sitemaps([root + p for p in DEFAULT_MAPS], deadline, full, bud)
    rd = root_domain(host)
    out = [u for u in dict.fromkeys(pages)
           if root_domain(get_domain(u)) == rd and not STATIC.search(urlparse(u).path)]
    if full:
        out.sort(key=lambda u: (urlparse(u).path.count("/"), len(u)))
    return out


# =====================================================================
# Contact-page detection (rule based, no AI)
# =====================================================================

LANG = re.compile(r"^[a-z]{2}([-_][a-z]{2})?$", re.I)
ENGLISH = {"en", "us", "uk", "gb", "ca", "au", "en-us", "en-gb", "en-ca", "en-au", "en_us", "en_gb"}
WRAPPERS = {"company", "about", "about-us", "pages", "page", "info", "corporate", "site",
            "help", "support", "legal", "web", "home"}
CONTACT_RE = re.compile(
    r"^(contact([-_]?(us|me|sales|form|page|info|now|today))?|get[-_]?in[-_]?touch|reach[-_]?(us|out)|"
    r"talk[-_]?to[-_]?(us|sales)|write[-_]?to[-_]?us|say[-_]?hello|kontakt(a|e)?|kontakt[-_]?oss|"
    r"contacto|cont[aá]ctanos|contato|fale[-_]?conosco|contatti|contattaci|contactez[-_]?nous|"
    r"nous[-_]?contacter|iletisim|kontak)$", re.I)
ABOUT_RE = re.compile(
    r"^(about([-_]?us)?|aboutus|team|our[-_]?team|company|who[-_]we[-_]are|impressum|imprint|"
    r"legal[-_]?notice|support|customer[-_]?(service|support|care)|help([-_]?cent(er|re))?|faq)$", re.I)
LEGAL_RE = re.compile(
    r"^(privacy([-_]?(policy|notice))?|terms([-_]?(of[-_]?(use|service)|and[-_]?conditions))?|legal|"
    r"cookie[-_]?(policy|notice)|gdpr|dmca|abuse|disclaimer|data[-_]?protection|refund[-_]?policy)$", re.I)
SUPPORT_TEXT = re.compile(
    r"^(support|help|help (center|centre)|customer (support|service|care)|about( us)?|our team|team|faq|imprint|impressum)$", re.I)
LEGAL_TEXT = re.compile(
    r"^(privacy( policy| notice)?|terms( (of (use|service)|and conditions|& conditions))?|legal( notice)?|cookie policy|gdpr)$", re.I)
CONTACT_TEXT = re.compile(
    r"^(contact(\s+us)?|get in touch|reach (us|out)|talk to (us|sales)|contact sales|write to us|"
    r"kontakt|contacto|contato|contatti|nous contacter|contactez[- ]nous)\b", re.I)
A_RE = re.compile(r'<a\s[^>]*?href\s*=\s*["\']([^"\']*)["\'][^>]*>(.{0,300}?)</a>', re.I | re.S)
TAG_RE = re.compile(r"<[^>]*>")


def classify(url):
    """-> (tier, key, score) or None.  tier 1=contact, 2=about/support/impressum, 3=privacy/terms.
    Only the LAST path segment is matched, so /blog/how-to-contact-us-123 never qualifies."""
    p = urlparse(url)
    segs = [s for s in p.path.split("/") if s]
    if not segs:
        return None
    last = re.sub(r"\.(html?|php|aspx?|jsp)$", "", segs[-1], flags=re.I).lower()
    prefix = [s.lower() for s in segs[:-1]]
    if len(prefix) > 2:
        return None
    pen = 0
    for s in prefix:
        if s in ENGLISH:
            continue
        if LANG.match(s):
            pen += 3                         # other language -> deprioritise
        elif s not in WRAPPERS:
            return None
    for tier, rx in ((1, CONTACT_RE), (2, ABOUT_RE), (3, LEGAL_RE)):
        if rx.match(last):
            key = "contact" if tier == 1 and last.startswith("contact") and "sales" not in last else last
            return tier, key, len(prefix) * 2 + pen + len(url) / 100 + (3 if p.query else 0)
    return None


def add_cand(best, tier, key, score, url):
    cur = best[tier].get(key)
    if cur is None or score < cur[0]:
        best[tier][key] = (score, url)


def pick(best, tier, limit):
    items = sorted(best[tier].values())
    if not items:
        return []
    top = items[0][0]
    return [u for s, u in items if s <= top + 4][:limit]


def homepage_links(base, text, host):
    """The site's own nav/footer tells us where its pages are (regex, no HTML parser = fast)."""
    out, rd = [], root_domain(host)
    for href, inner in A_RE.findall(text[:1_500_000]):
        href = html.unescape(href).strip()
        if not href or href.startswith(("#", "mailto:", "tel:", "javascript:", "sms:")):
            continue
        url = urldefrag(urljoin(base, href))[0].rstrip("/")
        pu = urlparse(url)
        if pu.scheme not in ("http", "https") or root_domain(get_domain(url)) != rd:
            continue
        if STATIC.search(pu.path):
            continue
        c = classify(url)
        if c:
            out.append((c[0], c[1], c[2] - 2, url))
            continue
        label = html.unescape(TAG_RE.sub(" ", inner)).strip()[:40]
        shallow = len([s for s in pu.path.split("/") if s]) <= 3
        if not shallow:
            continue
        if CONTACT_TEXT.match(label):
            out.append((1, "contact", 1.0, url))
        elif SUPPORT_TEXT.match(label):                      # e.g. footer "Support" -> help.site.com
            out.append((2, label.lower(), 2.0, url))
        elif LEGAL_TEXT.match(label):
            out.append((3, label.lower(), 2.0, url))
    return out


PROBES = ["/contact", "/contact-us", "/contactus", "/contact.html", "/get-in-touch"]


def probe_contact(root, bud=None):
    def one(path):
        r = http_get(root + path, timeout=(3, 6), total=8, budget=bud)
        if not r:
            return None
        final, data = r
        fp = urlparse(final).path.lower()
        if "contact" not in fp and "touch" not in fp:      # redirected to home = soft 404
            return None
        return final, data.decode("utf-8", "replace")
    with ThreadPoolExecutor(len(PROBES)) as ex:
        for res in ex.map(one, PROBES):
            if res:
                return res
    return None


# =====================================================================
# Email extraction  (linear-time: no HTML parser, no backtracking-prone regex)
# =====================================================================

_LOCAL = frozenset("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._%+-")
DOM_RE = re.compile(r"[a-zA-Z0-9-]+(?:\.[a-zA-Z0-9-]+)*\.[a-zA-Z]{2,}")
MAILTO_RE = re.compile(r"mailto:\s*([^\"'<>\s?]+)", re.I)
CF_HREF = re.compile(r"email-protection#([0-9a-fA-F]+)")
CF_ATTR = re.compile(r"data-cfemail=[\"']([0-9a-fA-F]+)")
SCRIPT_STYLE = re.compile(r"<(script|style)\b.*?</\1>", re.I | re.S)
UESC = re.compile(r"\\u00([0-9a-fA-F]{2})")
OBF_AT = re.compile(r"\s*[\[\(\{]\s*(?:at|@)\s*[\]\)\}]\s*", re.I)
OBF_DOT = re.compile(r"\s*[\[\(\{]\s*dot\s*[\]\)\}]\s*", re.I)
PHONE_PREFIX = re.compile(r"^[\d.\-+_%]{7,}(?=[a-zA-Z])")        # "5551234info@x.com" -> "info@x.com"
FILE_EXT = {"png", "jpg", "jpeg", "gif", "svg", "webp", "ico", "css", "js", "woff", "woff2", "ttf",
            "eot", "otf", "map", "json", "xml", "html", "htm", "php", "mp4", "mp3", "pdf", "zip",
            "avif", "bmp"}
JUNK_DOMAINS = {"sentry.io", "wixpress.com", "example.com", "example.org", "example.net",
                "domain.com", "email.com", "yourdomain.com", "yoursite.com", "yourwebsite.com",
                "yourcompany.com", "mysite.com", "test.com", "sample.com", "website.com",
                "company.com", "w3.org", "schema.org", "sentry-next.wixpress.com"}
JUNK_LOCAL = re.compile(
    r"^(no-?reply|donotreply|do-not-reply|mailer-daemon|postmaster|your|name|user(name)?|"
    r"firstname|lastname|first\.?last|john\.?doe|jane\.?doe|email|someone|example|test|sample)$", re.I)
LABEL_OK = re.compile(r"^[a-z0-9]([a-z0-9-]*[a-z0-9])?$")
FREE_NAMES = {"gmail", "googlemail", "yahoo", "ymail", "outlook", "hotmail", "live", "msn", "icloud",
              "aol", "protonmail", "proton", "gmx", "yandex", "qq", "rediffmail"}


def find_emails(text):
    """Find every '@' and expand around it. Linear time, unlike one big regex over the whole page."""
    out, i = [], text.find("@")
    while i != -1:
        j = i
        while j > 0 and i - j < 64 and text[j - 1] in _LOCAL:
            j -= 1
        if j < i:
            m = DOM_RE.match(text, i + 1, i + 300)
            if m:
                out.append(text[j:i] + "@" + m.group(0))
        i = text.find("@", i + 1)
    return out


def is_blocked(domain):
    return any(l in BLOCKED_LABELS for l in domain.lower().split("."))


def decode_cf(h):
    try:
        k = int(h[:2], 16)
        return "".join(chr(int(h[i:i + 2], 16) ^ k) for i in range(2, len(h), 2))
    except ValueError:
        return None


def clean_email(e):
    e = e.strip(".-_+%")
    if e.count("@") != 1:
        return None
    local, dom = e.rsplit("@", 1)
    local = PHONE_PREFIX.sub("", local)
    labels = dom.split(".")
    m = re.match(r"^[a-z]{2,}(?=[A-Z])", labels[-1])             # "info@x.comContact" -> ".com"
    if m:
        labels[-1] = m.group(0)
    local, labels = local.lower(), [l.lower() for l in labels]
    dom, tld = ".".join(labels), labels[-1]
    if not local or len(local) > 64 or ".." in local or local[0] == "." or local[-1] == ".":
        return None
    if len(dom) > 253 or not tld.isalpha() or not 2 <= len(tld) <= 24 or tld in FILE_EXT:
        return None
    if not all(LABEL_OK.match(l) for l in labels):
        return None
    if dom in JUNK_DOMAINS or any(dom.endswith("." + d) for d in JUNK_DOMAINS):
        return None
    if JUNK_LOCAL.match(local) or "sentry" in dom or re.search(r"@\d?x\.", f"{local}@{dom}"):
        return None
    if is_blocked(dom):
        return None
    return f"{local}@{dom}"


def extract_emails(raw):
    raw = UESC.sub(lambda m: chr(int(m.group(1), 16)), raw[:2_000_000])   # \u0040 -> @, \u003e -> >
    txt = html.unescape(raw)
    found = set(find_emails(txt))                                          # raw html, scripts, JSON-LD
    for m in MAILTO_RE.findall(txt):
        found.update(find_emails(unquote(m)))
    for h in CF_ATTR.findall(txt) + CF_HREF.findall(txt):                  # Cloudflare-protected
        found.update(find_emails(decode_cf(h) or ""))
    plain = TAG_RE.sub(" ", SCRIPT_STYLE.sub(" ", txt))
    plain = re.sub(r"\s+", " ", plain)
    plain = OBF_DOT.sub(".", OBF_AT.sub("@", plain))                       # "name [at] site [dot] com"
    found.update(find_emails(plain))
    return {c for c in map(clean_email, found) if c}


def etype(email, host):
    d = email.split("@", 1)[1]
    rd = root_domain(d)
    if rd == root_domain(host):
        return "own"
    return "free" if rd.split(".")[0] in FREE_NAMES else "other"


# =====================================================================
# Per-site pipeline
# =====================================================================

def swap_www(root):
    p = urlparse(root)
    n = p.netloc[4:] if p.netloc.startswith("www.") else "www." + p.netloc
    return f"{p.scheme}://{n}"


def empty_result(note, home=False):
    return {"contact": None, "emails": {}, "home": home, "note": note, "timeline": [], "retry": False,
            "sitemap_urls": None, "sitemap_count": 0}


def process_site(host, serp_url, a, st):
    """Fills the shared dict `st` as it goes, so a watchdog can still use partial results."""
    bud = Budget(max(20, a.site_timeout - 3))
    t0 = time.time()
    tl = st["timeline"]
    mark = lambda name: tl.append(f"{name}@{time.time() - t0:.0f}s")
    p = urlparse(serp_url)
    root = f"{p.scheme}://{p.netloc}"
    emails = st["emails"]

    def harvest(url, text):
        for e in extract_emails(text):
            emails.setdefault(e, url)

    # 1) homepage (its links reveal the contact/about/privacy pages, its footer often has an email)
    home = get_page(root + "/", bud=bud)
    why = getattr(_tl, "why", "error")
    if not home and why in ("error", "http"):                # maybe only www / only apex works
        alt = swap_www(root)
        home = get_page(alt + "/", fb=False, bud=bud)
        if home:
            root = alt
        else:
            why = getattr(_tl, "why", why)
    mark("home")
    if not home and why in ("timeout", "blocked", "budget"):  # nothing else will work either: stop early
        if why == "blocked":
            st["note"] = ("blocked by bot protection" +
                          (" (needs a real browser)" if creq else " (installing curl_cffi may help)"))
        else:
            st["note"] = "site did not respond in time"
            st["retry"] = True
        return
    st["home"] = bool(home)
    fb = bool(home)
    home_url = home[0] if home else None
    if home:
        harvest(home_url, home[1])

    best = {1: {}, 2: {}, 3: {}}
    c = classify(serp_url)
    if c:
        add_cand(best, c[0], c[1], c[2] - 1, serp_url)
    if home:
        for tier, key, score, url in homepage_links(home[0], home[1], host):
            add_cand(best, tier, key, score, url)

    # 2) no contact link on the homepage -> common paths first (fast), then sitemaps
    cache, sm_urls = {}, []
    if not best[1]:
        if bud.left() > 6:
            pr = probe_contact(root, bud)
            if pr:
                add_cand(best, 1, "contact", 0.0, pr[0])
                cache[pr[0]] = pr[1]
            mark("probe")
        else:
            bud.cut = True
    if a.save_sitemaps or not best[1]:
        if bud.left() > 6:
            secs = max(3, min(a.budget or 10 ** 6, bud.left() - 8))
            sm_urls = site_sitemap_urls(root, host, secs, a.save_sitemaps, bud)
            for u in sm_urls:
                c = classify(u)
                if c:
                    add_cand(best, c[0], c[1], c[2] + (0 if get_domain(u) == host else 5), u)
            mark("sitemap")
        else:
            bud.cut = True

    # 3) contact + about/support + privacy/legal (+ security.txt): ONE parallel round
    stage1 = pick(best, 1, 2)
    st["contact"] = stage1[0] if stage1 else None
    sec_url = root + "/.well-known/security.txt"
    items = [(u, fb) for u in stage1]                        # browser-fallback only for contact pages
    if a.extra:
        items += [(u, False) for u in pick(best, 2, 2) + pick(best, 3, 2)]
        items.append((sec_url, False))
    seen = {home_url, *cache}
    items = [(u, f) for u, f in items if not (u in seen or seen.add(u))]
    fetched = []
    if items:
        if bud.left() > 3:
            fetched = fetch_many(items, bud)
        else:
            bud.cut = True
    sec_page = None
    for url, pg in fetched:
        if pg:
            if url == sec_url:
                sec_page = pg
            else:
                harvest(url, pg[1])
    for url, text in cache.items():
        harvest(url, text)
    if not emails and sec_page:                              # last resort: security.txt contact address
        harvest(sec_page[0], sec_page[1])
    mark("pages")

    st["sitemap_urls"] = sm_urls if a.save_sitemaps else None
    st["sitemap_count"] = len(sm_urls)
    if not emails and (bud.cut or bud.slow):
        st["retry"] = True
        st["note"] = ("ran out of time (raise the per-site seconds)" if bud.cut
                      else "some pages timed out (slow server)")


# =====================================================================
# Questions for the user
# =====================================================================

def ask(prompt, default=""):
    s = input(f"{prompt}" + (f" [{default}]" if default != "" else "") + ": ").strip()
    return s or default


def ask_yes(prompt, default=False):
    s = input(f"{prompt} ({'Y/n' if default else 'y/N'}): ").strip().lower()
    return default if not s else s.startswith("y")


def ask_int(prompt, default, lo, hi):
    while True:
        s = ask(f"{prompt} ({lo}-{hi})", str(default))
        if s.isdigit() and lo <= int(s) <= hi:
            return int(s)
        print(f"   Please type a number from {lo} to {hi}.")


def load_settings():
    try:
        return json.loads(SETTINGS_FILE.read_text(encoding="utf-8"))
    except Exception:
        return {}


def save_settings(d):
    try:
        SETTINGS_FILE.write_text(json.dumps(d, indent=1), encoding="utf-8")
    except Exception:
        pass


def offer_cffi(settings):
    global creq
    if creq or settings.get("skip_cffi"):
        return
    print("\nSome websites (GoDaddy, Bluehost, Namecheap...) block simple scripts.")
    print("A free add-on called 'curl_cffi' makes this tool look like a normal Chrome browser,")
    print("so many of those sites can be read.")
    if ask_yes("Install it now? (about 10 seconds)", True):
        subprocess.run([sys.executable, "-m", "pip", "install", "curl_cffi", "-q"])
        try:
            from curl_cffi import requests as c
            creq = c
            print("   Installed.")
        except Exception:
            print("   Could not install it - continuing without it.")
    else:
        settings["skip_cffi"] = True
        save_settings(settings)


def wizard(a, settings):
    print("=" * 62)
    print("  Brave Leads  -  find websites, their contact pages and emails")
    print("=" * 62)
    print("Press Enter to accept the value shown in [brackets].\n")

    print("STEP 1 - Brave Search API key")
    saved = settings.get("api_key", "")
    if saved:
        key = ask(f"   Saved key {saved[:4]}...{saved[-4:]} found. Press Enter to use it, or paste a new one")
        a.key = key or saved
    else:
        a.key = ""
        while not a.key:
            a.key = ask("   Paste your API key")
    settings["api_key"] = a.key
    save_settings(settings)

    print("\nSTEP 2 - Keywords (what kind of websites are you looking for?)")
    print("   Type one keyword per line. Press Enter on an empty line when finished.")
    a.keywords = []
    while True:
        k = input(f"   Keyword {len(a.keywords) + 1}: ").strip()
        if not k:
            if a.keywords:
                break
            print("   Please enter at least one keyword.")
            continue
        a.keywords.append(k)

    print("\nSTEP 3 - Extra words to add after each keyword (optional)")
    print("   Example: if your keyword is 'web hosting' and you add 'contact',")
    print("   Brave searches for 'web hosting contact'. Separate several words with commas.")
    print("   Every extra word is a separate search and uses more API calls.")
    a.suffixes = ask("   Extra words (Enter = none)", "")

    print("\nSTEP 4 - How many result pages per search?")
    print("   Each page = 20 results = 1 API call. Usually results run out after about 6 pages.")
    a.pages = ask_int("   Pages", 10, 1, MAX_PAGES)

    print("\nSTEP 5 - Email options")
    a.own_only = ask_yes("   Keep ONLY emails on the website's own domain (skip gmail etc.)?", False)
    a.extra = ask_yes("   Also read each site's About / Support / Privacy pages? (finds more emails)", True)

    if ask_yes("\nShow advanced settings (speed, language...)?", False):
        a.site_timeout = ask_int("   Max seconds to spend on one website", a.site_timeout, 20, 600)
        a.sites = ask_int("   Websites to check at the same time", a.sites, 1, 150)
        a.conns = ask_int("   Connections open at the same time (lower it if your internet is slow)", a.conns, 4, 300)
        a.retry = ask_yes("   Automatically retry websites that were slow?", True)
        a.country = ask("   Search country code (ALL, US, GB, ...)", a.country)
        a.lang = ask("   Search language", a.lang)
        a.save_sitemaps = ask_yes("   Also save every sitemap URL to a file (much slower)?", False)
        a.debug = ask_yes("   Show timing details per website (for troubleshooting)?", False)
    offer_cffi(settings)


def get_config():
    ap = argparse.ArgumentParser(description="Brave search -> contact pages -> emails")
    ap.add_argument("--key", default=os.environ.get("BRAVE_API_KEY", ""), help="Brave API key (or env BRAVE_API_KEY)")
    ap.add_argument("--keyword", action="append", help="search keyword (repeat for several)")
    ap.add_argument("--suffixes", default="", help="comma list of words added after each keyword, one search each")
    ap.add_argument("--pages", type=int, default=10, help="Brave pages per search (max 10)")
    ap.add_argument("--delay", type=float, default=1.0, help="seconds between Brave requests")
    ap.add_argument("--country", default="ALL")
    ap.add_argument("--lang", default="en")
    ap.add_argument("--sites", type=int, default=32, help="websites processed in parallel")
    ap.add_argument("--conns", type=int, default=64, help="max simultaneous connections (all sites together)")
    ap.add_argument("--site-timeout", type=int, default=90, help="max seconds per website")
    ap.add_argument("--budget", type=int, default=12, help="sitemap seconds per site (0 = unlimited)")
    ap.add_argument("--no-retry", action="store_true", help="don't retry slow websites in a second pass")
    ap.add_argument("--no-extra-pages", action="store_true", help="read only contact pages (skip about/support/privacy)")
    ap.add_argument("--own-only", action="store_true", help="keep only emails on the site's own domain")
    ap.add_argument("--save-sitemaps", action="store_true", help="also write every sitemap URL to a txt (slower)")
    ap.add_argument("--debug", action="store_true", help="show per-website timing details")
    ap.add_argument("--out", default=str(OUTPUT_DIR), help="output folder")
    a = ap.parse_args()
    a.extra = not a.no_extra_pages
    a.retry = not a.no_retry

    settings = load_settings()
    a.interactive = not a.keyword
    if a.interactive:
        wizard(a, settings)
    else:
        a.keywords = a.keyword
        a.key = a.key or settings.get("api_key", "")
    if not a.key or not a.keywords:
        sys.exit("[!] API key and at least one keyword are required.")
    a.pages = min(max(a.pages, 1), MAX_PAGES)
    sufs = list(dict.fromkeys(s.strip() for s in a.suffixes.split(",") if s.strip())) or [""]
    a.queries = [(kw, f"{kw} {s}".strip()) for kw in dict.fromkeys(a.keywords) for s in sufs]
    return a


# =====================================================================
# Main
# =====================================================================

def run_batch(batch, a, workers, label=""):
    """Process websites in parallel -> ({host: result}, interrupted)."""
    results, started = {}, {}
    states = {h: empty_result("") for h, _ in batch}

    def run(host, url):
        started[host] = time.time()
        st = states[host]
        try:
            process_site(host, url, a, st)
        except Exception as e:
            st["note"] = f"error: {e}"
        st["secs"] = time.time() - started[host]
        return st

    def report(i, host, r):
        extra = f"  [{' '.join(r['timeline'])}]" if a.debug and r["timeline"] else ""
        print(f"[{label}{i}/{len(batch)}] {host}: contact={'yes' if r['contact'] else 'NO '} "
              f"emails={len(r['emails'])} home={'ok' if r['home'] else 'FAIL'} "
              f"{r.get('secs', 0):.0f}s" + (f"  ({r['note']})" if r["note"] else "") + extra, flush=True)

    ex = ThreadPoolExecutor(workers)
    futs = {ex.submit(run, h, u): h for h, u in batch}
    pending, n_done, interrupted = set(futs), 0, False
    try:
        while pending:
            done, pending = wait(pending, timeout=2, return_when=FIRST_COMPLETED)
            for f in done:
                host = futs[f]
                results[host] = f.result()
                n_done += 1
                report(n_done, host, results[host])
            now = time.time()
            for f in list(pending):                          # last-resort watchdog: keep partial results
                host = futs[f]
                if host in started and now - started[host] > a.site_timeout + 20:
                    pending.discard(f)
                    snap = dict(states[host])
                    snap["emails"] = dict(states[host]["emails"])
                    snap["note"] = snap["note"] or "ran out of time"
                    snap["retry"] = True
                    snap["secs"] = now - started[host]
                    results[host] = snap
                    n_done += 1
                    report(n_done, host, snap)
    except KeyboardInterrupt:
        interrupted = True
        print("\n[!] Stopped - saving what was collected.")
    ex.shutdown(wait=False, cancel_futures=True)
    return results, interrupted


def main():
    a = get_config()
    set_conns(a.conns)
    out_dir = Path(a.out)
    out_dir.mkdir(parents=True, exist_ok=True)

    if a.interactive:
        print(f"\nReady: {len(a.queries)} search(es) x up to {a.pages} pages = "
              f"up to {len(a.queries) * a.pages} Brave API calls.")
        for _, q in a.queries:
            print(f"   - {q}")
        if not ask_yes("Start now?", True):
            return
    print()

    t0 = time.time()
    sites, kw_of = collect_serp(a.key, a.queries, a.pages, a.delay, a.country, a.lang)
    print(f"\n[*] {len(sites)} unique websites found. Looking for contact pages and emails...\n", flush=True)
    if not sites:
        return

    results, interrupted = run_batch(sites, a, a.sites)

    # second chance: slow / timed-out websites with no email get a longer, gentler retry
    again = [(h, u) for h, u in sites if h in results and results[h].get("retry") and not results[h]["emails"]]
    if a.retry and again and not interrupted:
        print(f"\n[*] Retrying {len(again)} websites that were slow or timed out (more time, fewer at once)...\n", flush=True)
        a2 = SimpleNamespace(**vars(a))
        a2.site_timeout = a.site_timeout + 30
        res2, interrupted = run_batch(again, a2, max(8, a.sites // 2), label="retry ")
        for h, r in res2.items():
            old = results[h]
            if r["emails"] or r["home"] or not old["home"]:
                results[h] = r

    # ---------- write outputs (Brave order) ----------
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    safe = re.sub(r"[^a-zA-Z0-9_-]+", "_", a.keywords[0]).strip("_")[:40] or "search"
    if len(set(a.keywords)) > 1:
        safe += f"_plus{len(set(a.keywords)) - 1}"

    contacts = [results[h]["contact"] for h, _ in sites if h in results and results[h]["contact"]]
    cpath = out_dir / f"contact_pages_{safe}_{stamp}.txt"
    cpath.write_text("\n".join(contacts) + ("\n" if contacts else ""), encoding="utf-8")

    rows, no_email, reasons = [], [], Counter()
    for host, url in sites:
        r = results.get(host)
        if not r:
            continue
        kept = 0
        for e, src in sorted(r["emails"].items(), key=lambda kv: (etype(kv[0], host) != "own", kv[0])):
            t = etype(e, host)
            if a.own_only and t != "own":
                continue
            rows.append((host, e, t, src, r["contact"] or "", kw_of.get(host, "")))
            kept += 1
        if not kept:
            if r["note"]:
                reason = r["note"]
            elif not r["home"]:
                reason = "homepage unreachable"
            elif not r["contact"]:
                reason = "no contact page found on the site"
            else:
                reason = "contact page has no visible email (form / loaded by JavaScript)"
            reasons[reason] += 1
            no_email.append(f"{r['contact'] or url}  # {reason}")

    unique = list(dict.fromkeys(row[1] for row in rows))
    epath = out_dir / f"emails_{safe}_{stamp}.txt"
    epath.write_text("\n".join(unique) + ("\n" if unique else ""), encoding="utf-8")

    dpath = out_dir / f"emails_detail_{safe}_{stamp}.csv"
    with open(dpath, "w", newline="", encoding="utf-8-sig") as f:      # utf-8-sig: opens cleanly in Excel
        w = csv.writer(f)
        w.writerow(["site", "email", "type", "found_on", "contact_page", "keyword"])
        w.writerows(rows)

    if no_email:
        (out_dir / f"no_email_{safe}_{stamp}.txt").write_text("\n".join(no_email) + "\n", encoding="utf-8")

    if a.save_sitemaps:
        spath = out_dir / f"sitemap_urls_{safe}_{stamp}.txt"
        with open(spath, "w", encoding="utf-8") as f:
            for host, _ in sites:
                r = results.get(host)
                if r and r["sitemap_urls"]:
                    f.write(f"### {host}\n" + "\n".join(r["sitemap_urls"]) + "\n\n")
        print(f"[+] sitemap URLs -> {spath}")

    with_email = len({row[0] for row in rows})
    print(f"\n[+] {len(results)}/{len(sites)} websites processed in {time.time() - t0:.0f}s")
    print(f"[+] {len(contacts)} contact pages  -> {cpath}")
    print(f"[+] {len(unique)} unique emails from {with_email} websites -> {epath}")
    print(f"[+] details (site / type / source page / keyword) -> {dpath}")
    if no_email:
        print(f"[*] {len(no_email)} websites gave no email -> no_email_{safe}_{stamp}.txt")
        for reason, n in reasons.most_common():
            print(f"      {n:3d} x {reason}")
    tot = sum(STATS.values())
    if tot:
        pct = lambda k: 100 * STATS[k] / tot
        print(f"\n[*] Network health: {tot} requests - {pct('ok'):.0f}% ok, {pct('timeout'):.0f}% timed out, "
              f"{pct('blocked'):.0f}% blocked, {pct('error'):.0f}% connection errors")
        if pct("timeout") + pct("error") > 20:
            print("    Many requests failed - your connection looks overloaded. In the advanced settings, "
                  "set 'Connections open at the same time' to about 30.")
    print(f"\nFiles are in: {out_dir}")
    sys.stdout.flush()
    if a.interactive:
        try:
            input("\nPress Enter to close...")
        except EOFError:
            pass
    os._exit(0)                      # don't wait for any straggler threads


if __name__ == "__main__":
    main()
