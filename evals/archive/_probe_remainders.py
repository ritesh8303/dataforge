import json
import re
import urllib.request
from html import unescape

from lxml import html as lhtml


def get(url: str, accept: str = "*/*") -> str:
    req = urllib.request.Request(
        url, headers={"User-Agent": "Mozilla/5.0", "Accept": accept}
    )
    with urllib.request.urlopen(req, timeout=35) as r:
        return r.read().decode("utf-8", "replace")


def plain(html: str) -> str:
    doc = lhtml.fromstring(html)
    for bad in doc.xpath("//script|//style|//noscript"):
        try:
            bad.drop_tree()
        except Exception:
            pass
    return re.sub(r"\s+", " ", " ".join(doc.text_content().split())).strip()


# Ashby
url = "https://jobs.ashbyhq.com/clickhouse/99ec4a62-ec22-484e-ac1d-d291ad892114"
html = get(url)
print("ashby html", len(html))
m = re.search(r'<script id="__NEXT_DATA__"[^>]*>(.*?)</script>', html, re.S)
print("next_data", bool(m))
if m:
    data = json.loads(m.group(1))
    blob = json.dumps(data)
    print("next size", len(blob))
    # find description-like fields
    for key in ("descriptionHtml", "descriptionPlain", "description"):
        if key in blob:
            print("has", key)

# try ashby api job posting
api = "https://api.ashbyhq.com/posting-api/job-board/clickhouse?includeCompensation=true"
try:
    d = json.loads(get(api, "application/json"))
    print("ashby board jobs", len(d.get("jobs") or []))
    if d.get("jobs"):
        print(d["jobs"][0].keys())
except Exception as e:
    print("ashby api", e)

# greenhouse hellofresh
for board in ["hellofresh", "HelloFresh", "hellofreshgmbh", "hello-fresh"]:
    for jid in ["8068945", "8226101", "8002501"]:
        try:
            u = f"https://boards-api.greenhouse.io/v1/boards/{board}/jobs/{jid}"
            d = json.loads(get(u, "application/json"))
            print("GH OK", board, jid, len(d.get("content") or ""), d.get("title"))
        except Exception:
            pass

# EURES - try decode id and find API
eures = "https://europa.eu/eures/portal/jv-se/jv-details/MTI2NDktMTYyMzI5Mi0xLVMgMQ?jvDisplayLanguage=de&lang=de"
import base64

tok = "MTI2NDktMTYyMzI5Mi0xLVMgMQ"
print("eures token decoded", base64.b64decode(tok + "==").decode("utf-8", "replace"))
