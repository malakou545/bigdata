"""
Genere docs/slides.pptx depuis docs/slides.md (format maison :
sections `## N. Titre`, puces `-`, tableaux `|`, blocs ```).

Usage : python scripts/slides_to_pptx.py
"""
import re
from pathlib import Path

from pptx import Presentation
from pptx.util import Inches, Pt
from pptx.dml.color import RGBColor

ROOT = Path(__file__).resolve().parent.parent
SRC = ROOT / "docs" / "slides.md"
DST = ROOT / "docs" / "slides.pptx"

INK = RGBColor(0x1F, 0x2A, 0x37)
ACCENT = RGBColor(0x0B, 0x6E, 0xFD)
GREY = RGBColor(0x5B, 0x64, 0x70)


def add_text(slide, lines, top, height, size=18):
    box = slide.shapes.add_textbox(Inches(0.6), Inches(top),
                                   Inches(9.0), Inches(height))
    tf = box.text_frame
    tf.word_wrap = True
    first = True
    for kind, text in lines:
        p = tf.paragraphs[0] if first else tf.add_paragraph()
        first = False
        p.space_after = Pt(6)
        run = p.add_run()
        run.text = text
        f = run.font
        f.size = Pt(size if kind != "code" else size - 4)
        f.name = "Consolas" if kind == "code" else "Calibri"
        f.color.ink = INK if kind != "code" else GREY
        if kind == "title":
            f.bold = True
            f.size = Pt(size + 4)
            f.color.rgb = ACCENT
        elif kind == "bullet":
            p.level = 0
        elif kind == "quote":
            f.italic = True
            f.color.rgb = ACCENT


def parse(md):
    sections = re.split(r"^## ", md, flags=re.M)[1:]
    slides = []
    for sec in sections:
        lines = sec.strip().splitlines()
        head = lines[0].strip()
        m = re.match(r"^(\d+)\.\s*(.*)", head)
        title = m.group(2) if m else head
        body = []
        in_code = False
        for ln in lines[1:]:
            ln = ln.rstrip()
            if ln.startswith("```"):
                in_code = not in_code
                continue
            if in_code:
                body.append(("code", ln))
                continue
            if not ln.strip() or ln.strip() == "---":
                continue
            if ln.startswith("#"):
                continue
            if ln.lstrip().startswith("|"):
                cells = [c.strip() for c in ln.strip().strip("|").split("|")]
                if all(set(c) <= {"-", ":"} for c in cells):
                    continue
                body.append(("bullet", "  ".join(cells)))
                continue
            if ln.lstrip().startswith("- "):
                body.append(("bullet", "• " + ln.lstrip()[2:].strip()))
                continue
            if ln.lstrip().startswith(">"):
                body.append(("quote", ln.lstrip()[1:].strip()))
                continue
            body.append(("text", ln.strip()))
        slides.append((title, body))
    return slides


def main():
    md = SRC.read_text(encoding="utf-8")
    slides = parse(md)
    prs = Presentation()
    prs.slide_width = Inches(10)
    prs.slide_height = Inches(7.5)
    blank = prs.slide_layouts[6]

    for i, (title, body) in enumerate(slides):
        slide = prs.slides.add_slide(blank)
        # bandeau titre
        bar = slide.shapes.add_shape(1, 0, 0, prs.slide_width, Inches(0.9))
        bar.fill.solid()
        bar.fill.fore_color.rgb = INK
        bar.line.fill.background()
        tb = bar.text_frame
        tb.word_wrap = True
        p = tb.paragraphs[0]
        r = p.add_run()
        r.text = f"{i + 1:02d}  ·  {title}"
        r.font.size = Pt(26)
        r.font.bold = True
        r.font.color.rgb = RGBColor(0xFF, 0xFF, 0xFF)
        r.font.name = "Calibri"

        add_text(slide, [("title", t) for t in [""]] + body,
                 top=1.1, height=6.0, size=17)

    prs.save(DST)
    print(f"[pptx] {len(slides)} diapositives -> {DST}")


if __name__ == "__main__":
    main()
