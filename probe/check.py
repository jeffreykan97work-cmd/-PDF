import sys, glob, re, io, base64, html, unicodedata, subprocess
sys.path.insert(0, ".")
import app
from PIL import Image, ImageDraw
norm = lambda t: re.sub(r"[\W_]+", "", unicodedata.normalize("NFKC", t))
items = app.collect_month_articles(2026, 11)
content = {}
for lang in app.LANG_ORDER:
    for cat in app.CATEGORIES:
        for r in app.fetch_category_rows(lang, cat):
            content[(r["id"], lang)] = (r.get("metas") or {}).get("content") or ""
from pathlib import Path
from pypdf import PdfWriter
from playwright.sync_api import sync_playwright
out = Path("smg_tmp_2026_11"); out.mkdir(exist_ok=True); writer = PdfWriter()
with sync_playwright() as pw:
    browser = pw.chromium.launch()
    for seq, it in enumerate(items, 1):
        it["seq"] = seq
        if it["required"]:
            path, reason = app.render_language_pdf(browser, it, out, 3)
            print("RENDER", seq, it["lang"], bool(path), reason, "start page", len(writer.pages) + 1)
            writer.append(str(path))
    browser.close()
writer.write("SMG_Monthly_Report_check.pdf")
for seq, it in enumerate(items, 1):
    if not it["required"]: continue
    f = glob.glob(f"smg_tmp_2026_11/{seq:03d}_*.pdf")[0]
    text = norm(subprocess.run(["pdftotext", "-raw", f, "-"], capture_output=True, text=True).stdout)
    blocks = re.split(r"</(?:p|td|th|li|h\d|figcaption|div)>|<br\s*/?>", content[(it["id"], it["lang"])])
    chunks = [norm(html.unescape(re.sub(r"<[^>]+>", "", b))) for b in blocks]
    chunks = [c for c in chunks if len(c) >= 5]
    miss = [c for c in chunks if not all(c[i:i+5] in text for i in range(0, len(c)-4, 5))]
    print(f"COVER {seq:03d} {it['lang']} chunks={len(chunks)} partial={len(miss)}", [m[:30] for m in miss[:5]])
final = glob.glob("SMG_Monthly_Report_*.pdf")[0]
subprocess.run(["pdftoppm", "-r", "30", "-jpeg", final, "thumbs/p"], check=True)
files = sorted(glob.glob("thumbs/*.jpg"))
for n in range(0, len(files), 32):
    ims = [Image.open(f) for f in files[n:n+32]]; w, h = ims[0].size
    sheet = Image.new("RGB", (w*8+35, h*4+15), (255,0,255))
    for i, im in enumerate(ims):
        sheet.paste(im, ((i%8)*(w+5), (i//8)*(h+5)))
        ImageDraw.Draw(sheet).text(((i%8)*(w+5)+3, (i//8)*(h+5)+h-12), str(n+i+1), fill=(255,0,0))
    b = io.BytesIO(); sheet.save(b, "JPEG", quality=65); s = base64.b64encode(b.getvalue()).decode()
    for i in range(0, len(s), 2000): print(f"S{n//32}:" + s[i:i+2000])
