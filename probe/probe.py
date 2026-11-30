import json, re
from playwright.sync_api import sync_playwright

BASE = "https://www.dsmg.gov.mo"
CATS = ["bureau", "climate", "express", "event-promotion", "chatInfo"]
SKIP = re.compile(r"\.(png|jpe?g|gif|svg|webp|woff2?|ttf|css|ico|mp4)(\?|$)", re.I)

with sync_playwright() as pw:
    browser = pw.chromium.launch()
    for cat in CATS:
        ctx = browser.new_context(viewport={"width": 1400, "height": 900}, locale="zh-TW")
        page = ctx.new_page()
        seen = []
        page.on("response", lambda r: seen.append(r))
        url = f"{BASE}/zh-hant/{cat}"
        print(f"\n########## {url}")
        try:
            resp = page.goto(url, wait_until="domcontentloaded", timeout=60000)
            try:
                page.wait_for_load_state("networkidle", timeout=20000)
            except Exception:
                pass
            page.wait_for_timeout(4000)
            print("STATUS", resp.status if resp else None, "FINAL", page.url)
            for r in seen:
                req = r.request
                if req.resource_type not in ("xhr", "fetch", "document") or SKIP.search(r.url):
                    continue
                print("REQ", req.method, r.status, r.url)
                if req.post_data:
                    print("  POST", req.post_data[:600])
                if req.resource_type != "document":
                    try:
                        print("  BODY", r.text()[:1500].replace("\n", " "))
                    except Exception as e:
                        print("  BODY?", e)
            print("TEXT", json.dumps(page.inner_text("body")[:2500], ensure_ascii=False))
            links = page.eval_on_selector_all("a[href]", "els => els.map(e => [e.getAttribute('href'), (e.innerText||'').trim().slice(0,80)])")
            for l in links:
                print("LINK", json.dumps(l, ensure_ascii=False))
            main = page.evaluate("() => (document.querySelector('main') || document.body).outerHTML")
            main = re.sub(r"<svg.*?</svg>", "", main, flags=re.S)
            print("HTML", len(main), main[:6000].replace("\n", " "))
        except Exception as e:
            print("ERROR", type(e).__name__, e)
        ctx.close()
    browser.close()
