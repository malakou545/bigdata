#!/usr/bin/env python3
"""Exporte docs/rapport.md vers docs/rapport.docx et docs/rapport.pdf.

Usage : python scripts/rapport_export.py
Dependances : python-docx, reportlab (pas de pandoc requis).
"""
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SRC = ROOT / "docs" / "rapport.md"
DOCX_OUT = ROOT / "docs" / "rapport.docx"
PDF_OUT = ROOT / "docs" / "rapport.pdf"


def parse_markdown(text):
    """Retourne une liste de blocs : (type, data).
    types : title, h1..h4, para, bullet, code, quote, table."""
    lines = text.splitlines()
    blocks = []
    i = 0
    para_buf = []

    def flush_para():
        nonlocal para_buf
        if para_buf:
            blocks.append(("para", " ".join(para_buf).strip()))
            para_buf = []

    while i < len(lines):
        line = lines[i].rstrip()
        stripped = line.strip()

        if stripped.startswith("```"):
            flush_para()
            i += 1
            code = []
            while i < len(lines) and not lines[i].strip().startswith("```"):
                code.append(lines[i])
                i += 1
            i += 1
            blocks.append(("code", "\n".join(code)))
            continue

        if not stripped:
            flush_para()
            i += 1
            continue

        if stripped == "---":
            flush_para()
            i += 1
            continue

        if stripped.startswith("|") and stripped.endswith("|"):
            flush_para()
            table = []
            while i < len(lines) and lines[i].strip().startswith("|"):
                cells = [c.strip() for c in lines[i].strip().strip("|").split("|")]
                if not all(re.fullmatch(r":?-{2,}:?", c or "-") for c in cells):
                    table.append(cells)
                i += 1
            blocks.append(("table", table))
            continue

        m = re.match(r"^(#{1,4})\s+(.*)", stripped)
        if m:
            flush_para()
            blocks.append((f"h{len(m.group(1))}", m.group(2).strip()))
            i += 1
            continue

        if stripped.startswith("- ") or stripped.startswith("* "):
            flush_para()
            blocks.append(("bullet", stripped[2:].strip()))
            i += 1
            continue

        m = re.match(r"^\d+\.\s+(.*)", stripped)
        if m:
            flush_para()
            blocks.append(("num", m.group(1).strip()))
            i += 1
            continue

        if stripped.startswith("> "):
            flush_para()
            blocks.append(("quote", stripped[2:].strip()))
            i += 1
            continue

        para_buf.append(stripped)
        i += 1

    flush_para()
    return blocks


def inline_runs(text):
    """Decoupe le texte en segments (texte, gras)."""
    runs = []
    for part in re.split(r"(\*\*[^*]+\*\*|`[^`]+`)", text):
        if not part:
            continue
        if part.startswith("**") and part.endswith("**"):
            runs.append((part[2:-2], True, False))
        elif part.startswith("`") and part.endswith("`"):
            runs.append((part[1:-1], False, True))
        else:
            runs.append((part, False, False))
    return runs


def to_pdf(blocks):
    from reportlab.lib import colors
    from reportlab.lib.pagesizes import A4
    from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
    from reportlab.lib.units import cm
    from reportlab.platypus import (Preformatted, SimpleDocTemplate,
                                    Paragraph, Spacer, Table, TableStyle)

    styles = getSampleStyleSheet()
    st_title = ParagraphStyle("t", parent=styles["Title"], fontSize=24,
                              spaceAfter=20)
    st_h1 = ParagraphStyle("h1", parent=styles["Heading1"], fontSize=18,
                           spaceBefore=24, spaceAfter=12, textColor=colors.HexColor("#1a3a6b"))
    st_h2 = ParagraphStyle("h2", parent=styles["Heading2"], fontSize=15,
                           spaceBefore=18, spaceAfter=9, textColor=colors.HexColor("#1a3a6b"))
    st_h3 = ParagraphStyle("h3", parent=styles["Heading3"], fontSize=13,
                           spaceBefore=14, spaceAfter=7, textColor=colors.HexColor("#333333"))
    st_h4 = ParagraphStyle("h4", parent=styles["Heading4"], fontSize=12,
                           spaceBefore=12, spaceAfter=6, textColor=colors.HexColor("#333333"))
    st_body = ParagraphStyle("b", parent=styles["BodyText"], fontSize=12,
                             leading=17, spaceAfter=8)
    st_bullet = ParagraphStyle("bl", parent=st_body, leftIndent=18,
                               bulletIndent=6, spaceAfter=5)
    st_quote = ParagraphStyle("q", parent=st_body, leftIndent=18,
                              textColor=colors.HexColor("#555555"), fontSize=11.5)
    st_code = ParagraphStyle("c", parent=styles["Code"], fontSize=9.5,
                             leading=13, backColor=colors.HexColor("#f4f4f4"),
                             borderPadding=8)

    def inline(text):
        """Convertit le markdown inline en mini-HTML reportlab."""
        text = text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
        text = re.sub(r"\*\*([^*]+)\*\*", r"<b>\1</b>", text)
        text = re.sub(r"`([^`]+)`", r'<font face="Courier" size="8.5">\1</font>', text)
        return text

    story = []
    story.append(Spacer(1, 6 * cm))
    story.append(Paragraph("Rapport technique", st_title))
    story.append(Paragraph(
        "AML Decision Platform — Architecture Kappa, médaillon "
        "Bronze / Silver / Gold sur Delta Lake", st_body))
    story.append(Spacer(1, 18))
    story.append(Paragraph(
        "Projet Processus Décisionnel BigData — Anti-Blanchiment (LCB-FT)<br/>"
        "Décembre 2026 — stack Docker Compose locale", st_quote))
    story.append(Spacer(1, 10 * cm))
    for bi, (kind, data) in enumerate(blocks):
        if bi == 0 and kind == "h1":
            continue  # titre déjà sur la page de couverture
        if kind == "h1":
            story.append(Paragraph(inline(data), st_h1))
        elif kind == "h2":
            story.append(Paragraph(inline(data), st_h2))
        elif kind == "h3":
            story.append(Paragraph(inline(data), st_h3))
        elif kind == "h4":
            story.append(Paragraph(inline(data), st_h4))
        elif kind == "para":
            story.append(Paragraph(inline(data), st_body))
        elif kind == "bullet":
            story.append(Paragraph(inline(data), st_bullet, bulletText="•"))
        elif kind == "num":
            story.append(Paragraph(inline(data), st_bullet))
        elif kind == "quote":
            story.append(Paragraph(inline(data), st_quote))
        elif kind == "code":
            story.append(Preformatted(data, st_code))
            story.append(Spacer(1, 4))
        elif kind == "table":
            ncol = max(len(r) for r in data)
            rows = []
            for ri, row in enumerate(data):
                cells = [(inline(c) if ri > 0 else f"<b>{inline(c)}</b>")
                         for c in row]
                cells += [""] * (ncol - len(cells))
                rows.append([Paragraph(c, st_body) for c in cells])
            t = Table(rows, repeatRows=1)
            t.setStyle(TableStyle([
                ("GRID", (0, 0), (-1, -1), 0.4, colors.HexColor("#bbbbbb")),
                ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#e8edf5")),
                ("VALIGN", (0, 0), (-1, -1), "TOP"),
                ("LEFTPADDING", (0, 0), (-1, -1), 4),
                ("RIGHTPADDING", (0, 0), (-1, -1), 4),
                ("TOPPADDING", (0, 0), (-1, -1), 3),
                ("BOTTOMPADDING", (0, 0), (-1, -1), 3),
            ]))
            story.append(t)
            story.append(Spacer(1, 8))

    doc = SimpleDocTemplate(str(PDF_OUT), pagesize=A4,
                            leftMargin=2.5 * cm, rightMargin=2.5 * cm,
                            topMargin=2.5 * cm, bottomMargin=2.5 * cm,
                            title="Rapport technique — AML Decision Platform")
    doc.build(story)
    return doc.page


def to_docx(blocks):
    from docx import Document
    from docx.shared import Pt, RGBColor, Cm

    doc = Document()
    for section in doc.sections:
        section.top_margin = Cm(2)
        section.bottom_margin = Cm(2)
        section.left_margin = Cm(2)
        section.right_margin = Cm(2)

    style = doc.styles["Normal"]
    style.font.name = "Calibri"
    style.font.size = Pt(10.5)

    for kind, data in blocks:
        if kind in ("h1", "h2", "h3", "h4"):
            lvl = int(kind[1])
            doc.add_heading(re.sub(r"[`*]", "", data), level=min(lvl, 4))
        elif kind == "para":
            p = doc.add_paragraph()
            for txt, bold, code in inline_runs(data):
                run = p.add_run(txt)
                run.bold = bold
                if code:
                    run.font.name = "Consolas"
                    run.font.size = Pt(9)
        elif kind == "bullet":
            p = doc.add_paragraph(style="List Bullet")
            for txt, bold, code in inline_runs(data):
                run = p.add_run(txt)
                run.bold = bold
                if code:
                    run.font.name = "Consolas"
                    run.font.size = Pt(9)
        elif kind == "num":
            doc.add_paragraph(re.sub(r"[`*]", "", data), style="List Number")
        elif kind == "quote":
            p = doc.add_paragraph()
            p.paragraph_format.left_indent = Cm(0.75)
            for txt, bold, code in inline_runs(data):
                run = p.add_run(txt)
                run.italic = True
                run.bold = bold
                if code:
                    run.font.name = "Consolas"
        elif kind == "code":
            for cline in data.splitlines():
                p = doc.add_paragraph()
                p.paragraph_format.space_after = Pt(0)
                run = p.add_run(cline if cline else " ")
                run.font.name = "Consolas"
                run.font.size = Pt(8.5)
            doc.add_paragraph()
        elif kind == "table":
            ncol = max(len(r) for r in data)
            t = doc.add_table(rows=len(data), cols=ncol)
            t.style = "Light Grid Accent 1"
            for ri, row in enumerate(data):
                for ci in range(ncol):
                    cell = t.cell(ri, ci)
                    cell.text = row[ci] if ci < len(row) else ""
                    for p in cell.paragraphs:
                        for run in p.runs:
                            if ri == 0:
                                run.bold = True
                            run.font.size = Pt(9)
    doc.save(str(DOCX_OUT))


if __name__ == "__main__":
    blocks = parse_markdown(SRC.read_text(encoding="utf-8"))
    npages = to_pdf(blocks)
    to_docx(blocks)
    print(f"PDF : {PDF_OUT} ({npages} pages)")
    print(f"DOCX: {DOCX_OUT}")
