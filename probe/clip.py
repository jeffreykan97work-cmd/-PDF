import sys, json, glob, re
sys.path.insert(0, ".")
from playwright.sync_api import sync_playwright
from pypdf import PdfReader
import app

pid = "6ae2246f-a819-7201-00fb-56a2796cdda9"
url = f"{app.BASE_URL}/zh-hant/detail?id={pid}&type=news"
with sync_playwright() as pw:
    b = pw.chromium.launch(); page = b.new_context(viewport={"width":1400,"height":900}, locale="zh-TW").new_page()
    page.goto(url); app._wait_for_article(page, 0); app._prepare_live_page_for_pdf(page)
    page.set_viewport_size({"width": 794, "height": 1123}); page.wait_for_timeout(1000)
    print("CONTENT", json.dumps(page.inner_text(".ck-content"), ensure_ascii=False))
    print("BOXES", json.dumps(page.evaluate("""() => { const out=[]; let e=document.querySelector('.ck-content'); const all=[...e.querySelectorAll('*')]; for(let p=e;p;p=p.parentElement) all.push(p);
      for (const x of all) { const s=getComputedStyle(x); if (s.overflow!=='visible' || ['flex','grid','inline-block','table'].includes(s.display) || s.position!=='static') out.push([x.tagName, String(x.className).slice(0,60), s.display, s.overflow, s.position, s.height, x.scrollHeight, x.clientHeight, (x.getAttribute('style')||'').slice(0,120)]); } return out; }"""), ensure_ascii=False))
    b.close()
for f in glob.glob("smg_tmp_*/*.pdf"): pass
