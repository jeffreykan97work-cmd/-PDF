import json, re
from playwright.sync_api import sync_playwright

BASE = "https://www.dsmg.gov.mo"
CATS = ["bureau", "climate", "express", "event-promotion", "chatInfo"]

def slim(o, n=160):
    if isinstance(o, dict): return {k: slim(v, n) for k, v in o.items()}
    if isinstance(o, list): return [slim(v, n) for v in o[:6]]
    if isinstance(o, str) and len(o) > n: return o[:n] + f"…({len(o)})"
    return o

def show(tag, o, n=160):
    print(tag, json.dumps(slim(o, n), ensure_ascii=False))

def hook(page):
    def on(r):
        if "/api/cms/posts" in r.url:
            h = r.request.all_headers()
            print("APIREQ", r.status, r.url)
            show("  HDR", {k: v for k, v in h.items() if not k.startswith(("sec-", ":"))}, 300)
            try: show("  RESP", r.json())
            except Exception as e: print("  RESP?", e)
    page.on("response", on)

def settle(page, url):
    print("\n########## PAGE", url)
    page.goto(url, wait_until="domcontentloaded", timeout=60000)
    try: page.wait_for_load_state("networkidle", timeout=20000)
    except Exception: pass
    page.wait_for_timeout(3000)

with sync_playwright() as pw:
    browser = pw.chromium.launch()
    ids = {}
    for fe in ["zh-hant", "pt", "en"]:
        ctx = browser.new_context(viewport={"width": 1400, "height": 900})
        page = ctx.new_page(); hook(page)
        settle(page, f"{BASE}/{fe}/bureau")
        for cat in CATS:
            r = ctx.request.get(f"{BASE}/api/cms/posts?postType=news&page=1&pageSize=100&categories={cat}&includeRelated=true")
            d = r.json().get("data", {})
            rows = d.get("data", [])
            print("LIST(no header)", fe, cat, r.status, "total", d.get("total"), "pageSize", d.get("pageSize"), "got", len(rows))
            for x in rows[:20]:
                print("  ROW", x["onlineAt"], x.get("inputAt"), x.get("languages"), x["id"], x.get("postTitle","")[:50], [c["slug"] for c in x.get("categories", [])], sorted(x.get("metas", {})))
            if fe == "zh-hant" and cat == "bureau":
                show("FULLROW", rows[0], 100)
                ids["a"] = rows[0]["id"]
                other = [x for x in rows if x.get("languages") != rows[0].get("languages")]
                if other: show("OTHERLANGROW", other[0], 100); ids["b"] = other[0]["id"]
            if fe == "zh-hant" and cat == "chatInfo": ids["c"] = rows[0]["id"]
        ctx.close()
    for key, pid in ids.items():
        for fe in ["zh-hant", "pt", "en"]:
            ctx = browser.new_context(viewport={"width": 1400, "height": 900})
            page = ctx.new_page(); hook(page)
            try:
                settle(page, f"{BASE}/{fe}/detail?id={pid}&type=news")
                print("FINAL", page.url, "TITLE", page.title())
                print("H", page.eval_on_selector_all("h1,h2,h3", "e => e.map(x => [x.tagName, x.className.slice(0,80), x.innerText.slice(0,100)])"))
                print("TEXT", json.dumps(page.inner_text("body")[:2200], ensure_ascii=False))
                tree = page.evaluate("""() => { const out=[]; const walk=(e,d)=>{ if(d>6) return; for(const c of e.children){ if(['SCRIPT','STYLE','svg','LINK'].includes(c.tagName)) continue; const r=c.getBoundingClientRect(); out.push('  '.repeat(d)+c.tagName+' '+Math.round(r.width)+'x'+Math.round(r.height)+' ['+Object.keys(c.dataset).join(',')+'] '+String(c.className).slice(0,110)); walk(c,d+1);} }; walk(document.body,0); return out.slice(0,120); }""")
                print("\n".join(tree))
                print("IMGS", page.eval_on_selector_all("img", "e => e.map(x => [x.src.slice(-90), x.naturalWidth, x.naturalHeight, Math.round(x.getBoundingClientRect().width), x.loading])"))
                if key == "a":
                    page.emulate_media(media="screen")
                    pdf = page.pdf(format="A4", print_background=True)
                    print("PDF bytes", len(pdf), "pages", len(re.findall(rb"/Type\s*/Page[^s]", pdf)))
            except Exception as e:
                print("ERROR", type(e).__name__, e)
            ctx.close()
    browser.close()
