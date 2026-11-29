#!/usr/bin/env python3
"""Render this review packet. This does not build or execute RustFlow."""
from pathlib import Path
import re, html, json
from xml.sax.saxutils import escape
from reportlab.lib import colors
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.platypus import BaseDocTemplate, PageTemplate, Frame, Paragraph, Spacer, PageBreak, Table, TableStyle, XPreformatted, HRFlowable, KeepTogether
from reportlab.platypus.tableofcontents import TableOfContents

ROOT = Path(__file__).resolve().parent
PAGE_W, PAGE_H = A4
MARGIN = 44
WIDTH = PAGE_W - MARGIN * 2
TEAL, ACCENT, INK, GRAY, LIGHT = [colors.HexColor(x) for x in ["#123D47","#087E8B","#20343E","#53656D","#EDF4F6"]]
FONTROOT = Path("/usr/share/fonts/truetype/dejavu")
TICK = chr(96)
FENCE = TICK * 3
for name, file in [("ReviewSans","DejaVuSans.ttf"),("ReviewSans-Bold","DejaVuSans-Bold.ttf"),("ReviewSans-Oblique","DejaVuSans-Oblique.ttf"),("ReviewMono","DejaVuSansMono.ttf")]:
    pdfmetrics.registerFont(TTFont(name, str(FONTROOT/file)))
pdfmetrics.registerFontFamily("ReviewSans",normal="ReviewSans",bold="ReviewSans-Bold",italic="ReviewSans-Oblique")
styles = getSampleStyleSheet()
styles.add(ParagraphStyle("BodyReview",fontName="ReviewSans",fontSize=9.1,leading=13.6,textColor=INK,spaceAfter=7,splitLongWords=True))
styles.add(ParagraphStyle("SmallReview",parent=styles["BodyReview"],fontSize=8.2,leading=11.6,textColor=GRAY))
styles.add(ParagraphStyle("H1Review",fontName="ReviewSans-Bold",fontSize=21,leading=26,textColor=TEAL,spaceBefore=13,spaceAfter=12,keepWithNext=True))
styles.add(ParagraphStyle("H2Review",fontName="ReviewSans-Bold",fontSize=14,leading=18,textColor=TEAL,spaceBefore=15,spaceAfter=8,keepWithNext=True))
styles.add(ParagraphStyle("H3Review",fontName="ReviewSans-Bold",fontSize=11,leading=15,textColor=TEAL,spaceBefore=10,spaceAfter=6,keepWithNext=True))
styles.add(ParagraphStyle("CellReview",parent=styles["BodyReview"],fontSize=8.0,leading=11.2,spaceAfter=0))
styles.add(ParagraphStyle("HeadCellReview",parent=styles["CellReview"],fontName="ReviewSans-Bold",textColor=colors.white))
styles.add(ParagraphStyle("CodeReview",fontName="ReviewMono",fontSize=7.7,leading=11.2,textColor=TEAL,leftIndent=9,rightIndent=8,spaceBefore=5,spaceAfter=9,backColor=LIGHT,borderPadding=8))
styles.add(ParagraphStyle("BulletReview",parent=styles["BodyReview"],leftIndent=13,firstLineIndent=-8,spaceAfter=4))
styles.add(ParagraphStyle("TOCReview",fontName="ReviewSans",fontSize=9,leading=13,textColor=INK,leftIndent=0,firstLineIndent=0,spaceBefore=4))

def normalize(s):
    return s.replace("\u2014"," - ").replace("\u2013","-").replace("\u2011","-").replace("\u2192"," -> ")

def inline(s):
    s = normalize(s)
    links = []
    def hold(m):
        links.append((m.group(1),m.group(2)))
        return f"LINKTOKEN{len(links)-1}END"
    s = re.sub(r"\[([^\]]+)\]\(([^)]+)\)",hold,s)
    s = escape(s)
    s = re.sub(r"\*\*(.+?)\*\*",r"<b>\1</b>",s)
    s = re.sub(r"(?<!\*)\*([^*]+)\*(?!\*)",r"<i>\1</i>",s)
    s = re.sub(TICK+"([^"+TICK+"]+)"+TICK,r'<font name="ReviewMono">\1</font>',s)
    for i,(label,url) in enumerate(links):
        replacement = escape(label)
        if url.startswith(("https://","http://")):
            replacement = f'<a href="{escape(url)}" color="#087E8B">{replacement}</a>'
        s = s.replace(f"LINKTOKEN{i}END",replacement)
    return s

def blocks(md):
    lines = md.splitlines()
    i = 0
    while i < len(lines):
        line = lines[i]
        if not line.strip():
            i += 1
            continue
        if line.startswith(FENCE):
            i += 1
            buf = []
            while i < len(lines) and not lines[i].startswith(FENCE):
                buf.append(lines[i]); i += 1
            i += 1
            yield ("code","\n".join(buf)); continue
        if line.startswith("    "):
            buf = []
            while i < len(lines) and (lines[i].startswith("    ") or not lines[i].strip()):
                buf.append(lines[i][4:] if lines[i].startswith("    ") else ""); i += 1
            yield ("code","\n".join(buf).rstrip()); continue
        m = re.match(r"^(#{1,4})\s+(.+)$",line)
        if m:
            yield ("heading",(len(m.group(1)),m.group(2))); i += 1; continue
        if line.startswith("|"):
            rows = []
            while i < len(lines) and lines[i].startswith("|"):
                row = [c.strip() for c in lines[i].strip().strip("|").split("|")]
                if not all(re.fullmatch(r":?-+:?",c) for c in row):
                    rows.append(row)
                i += 1
            yield ("table",rows); continue
        m = re.match(r"^(-|\d+\.)\s+(.+)$",line)
        if m:
            yield ("bullet",(m.group(1),m.group(2))); i += 1; continue
        buf = [line]; i += 1
        while i < len(lines) and lines[i].strip():
            if re.match(r"^(#{1,4}\s|[-]\s|\d+\.\s|\||    )",lines[i]) or lines[i].startswith(FENCE):
                break
            buf.append(lines[i]); i += 1
        yield ("paragraph"," ".join(buf))

def table_widths(rows):
    n = len(rows[0])
    if n == 2: return [WIDTH*.31,WIDTH*.69]
    if n == 3: return [WIDTH*.23,WIDTH*.39,WIDTH*.38]
    if n == 4: return [WIDTH*.18,WIDTH*.29,WIDTH*.28,WIDTH*.25]
    return [WIDTH/n]*n

class ReviewDoc(BaseDocTemplate):
    def __init__(self,path):
        super().__init__(str(path),pagesize=A4,title="RustFlow architecture review and revised development plan",author="Architecture review",leftMargin=MARGIN,rightMargin=MARGIN,topMargin=49,bottomMargin=45)
        frame=Frame(MARGIN,45,WIDTH,PAGE_H-94,id="normal",leftPadding=0,rightPadding=0,topPadding=0,bottomPadding=0)
        self.addPageTemplates(PageTemplate(id="review",frames=frame,onPage=self.footer))
        self.heading_count=0
    def beforeDocument(self):
        self.heading_count=0
    def footer(self,canvas,doc):
        canvas.saveState()
        canvas.setStrokeColor(colors.HexColor("#CFDDE1"))
        canvas.line(MARGIN,32,PAGE_W-MARGIN,32)
        canvas.setFont("ReviewSans",7);canvas.setFillColor(GRAY)
        canvas.drawString(MARGIN,20,"RUSTFLOW  /  PROPOSED ARCHITECTURE  /  29 NOVEMBER 2026")
        canvas.drawRightString(PAGE_W-MARGIN,20,str(doc.page));canvas.restoreState()
    def afterFlowable(self,f):
        if isinstance(f,Paragraph) and getattr(f,"_toc",False):
            self.heading_count+=1;key="h"+str(self.heading_count)
            self.canv.bookmarkPage(key)
            self.notify("TOCEntry",(0,f.getPlainText(),self.page,key))

def pdf_blocks(md,toc=True,skip_title=False):
    out=[];first=True
    for kind,data in blocks(md):
        if kind=="heading":
            level,label=data
            if first and level==1 and skip_title:
                first=False;continue
            p=Paragraph(inline(label),styles["H1Review" if level==1 else "H2Review" if level==2 else "H3Review"])
            p._toc=toc and level<=2;out.append(p)
        elif kind=="paragraph":
            out.append(Paragraph(inline(data),styles["BodyReview"]))
        elif kind=="bullet":
            marker,label=data;out.append(Paragraph(inline(marker+" "+label),styles["BulletReview"]))
        elif kind=="code":
            out.append(KeepTogether([XPreformatted(escape(normalize(data)),styles["CodeReview"])]))
        elif kind=="table" and data:
            cells=[[Paragraph(inline(c),styles["HeadCellReview" if i==0 else "CellReview"]) for c in row] for i,row in enumerate(data)]
            table=Table(cells,colWidths=table_widths(data),repeatRows=1,hAlign="LEFT",splitByRow=1)
            vertical_pad=5 if len(data)>1 and data[1][0].startswith("WP01:") else 7
            table.setStyle(TableStyle([
                ("BACKGROUND",(0,0),(-1,0),TEAL),("VALIGN",(0,0),(-1,-1),"TOP"),
                ("LEFTPADDING",(0,0),(-1,-1),7),("RIGHTPADDING",(0,0),(-1,-1),7),
                ("TOPPADDING",(0,0),(-1,-1),vertical_pad),("BOTTOMPADDING",(0,0),(-1,-1),vertical_pad),
                ("ROWBACKGROUNDS",(0,1),(-1,-1),[colors.white,LIGHT]),
                ("LINEBELOW",(0,-1),(-1,-1),.4,colors.HexColor("#C6D7DC"))
            ]))
            out.extend([Spacer(1,4),table,Spacer(1,10)])
        first=False
    return out

def html_inline(s):
    s=html.escape(s)
    s=re.sub(r"\[([^\]]+)\]\(([^)]+)\)",r'<a href="\2">\1</a>',s)
    s=re.sub(r"\*\*(.+?)\*\*",r"<strong>\1</strong>",s)
    return re.sub(TICK+"([^"+TICK+"]+)"+TICK,r"<code>\1</code>",s)

def html_blocks(md,prefix):
    parts=[]
    for kind,data in blocks(md):
        if kind=="heading":
            n,label=data;key=prefix+"-"+re.sub(r"[^a-z0-9]+","-",label.lower()).strip("-")
            parts.append(f'<h{n} id="{key}">{html_inline(label)}</h{n}>')
        elif kind=="paragraph": parts.append("<p>"+html_inline(data)+"</p>")
        elif kind=="bullet": parts.append('<p class="bullet">'+html_inline(data[0]+" "+data[1])+"</p>")
        elif kind=="code": parts.append("<pre><code>"+html.escape(data)+"</code></pre>")
        elif kind=="table":
            parts.append('<div class="table-wrap"><table>')
            for i,row in enumerate(data):
                tag="th" if i==0 else "td"
                parts.append("<tr>"+"".join(f"<{tag}>{html_inline(c)}</{tag}>" for c in row)+"</tr>")
            parts.append("</table></div>")
    return "\n".join(parts)

def main():
    main_md=(ROOT/"REVISED-PLAN.md").read_text()
    protocol_md=(ROOT/"PROTOCOLS.md").read_text()
    sources_md=(ROOT/"SOURCES.md").read_text()
    workflow_md=(ROOT/"WORKFLOW-CASE-STUDY.md").read_text()
    placement_md=(ROOT/"WORKER-PLACEMENT.md").read_text()
    story=[Spacer(1,45)]
    story.append(Paragraph("RUSTFLOW",ParagraphStyle("Kicker",fontName="ReviewSans-Bold",fontSize=12,leading=16,textColor=ACCENT,spaceAfter=19)))
    story.append(Paragraph("Architecture review<br/>and revised<br/>development plan",ParagraphStyle("Cover",fontName="ReviewSans-Bold",fontSize=32,leading=39,textColor=TEAL,spaceAfter=18)))
    story.append(Paragraph("29 November 2026 · Proposed revision 3.2",styles["SmallReview"]))
    story.extend([Spacer(1,19),HRFlowable(width="100%",thickness=2,color=ACCENT),Spacer(1,20)])
    story.append(Paragraph("<b>Keep the task-centered data-platform model.</b> Make shared-backend execution, recovery, portability and static inspection concrete. Choose persistence formats from the workload.",ParagraphStyle("CoverLead",parent=styles["BodyReview"],fontSize=12,leading=18)))
    story.append(Spacer(1,12))
    for label,body in [
        ("Execution","Ordinary tasks, asset materialization, partitions, sensors and schedules share one lifecycle."),
        ("Coordination","SQLite for local testing; PostgreSQL for shared ACID coordination. S3 stores artifacts and history."),
        ("Storage","Indexed operational state, immutable artifacts, and batched Parquet for analytical history."),
        ("Workflow","Sparse batches, schema history, materialization conditions, ordered execution and manual recovery."),
        ("Workers","Task/group eligibility, optional stable assignment and safe reassignment; no worker asset ownership."),
        ("Review scope","Source assessment and proposed contracts. No product implementation or benchmark is claimed.")
    ]:
        story.append(Paragraph(f"<b>{label}</b>  {body}",styles["BodyReview"]))
    story.extend([PageBreak(),Paragraph("Contents",styles["H1Review"])])
    toc=TableOfContents();toc.levelStyles=[styles["TOCReview"]];story.extend([toc,PageBreak()])
    story.extend(pdf_blocks(main_md,toc=True,skip_title=True))
    heading=Paragraph("Appendix A · Protocol contracts",styles["H1Review"]);heading._toc=True
    story.extend([PageBreak(),heading])
    story.extend(pdf_blocks(protocol_md,toc=False,skip_title=True))
    heading=Paragraph("Appendix B · Incremental workflow",styles["H1Review"]);heading._toc=True
    story.extend([PageBreak(),heading])
    story.extend(pdf_blocks(workflow_md,toc=False,skip_title=True))
    heading=Paragraph("Appendix C · Task policies for workers",styles["H1Review"]);heading._toc=True
    story.extend([PageBreak(),heading])
    story.extend(pdf_blocks(placement_md,toc=False,skip_title=True))
    heading=Paragraph("Appendix D · Primary sources",styles["H1Review"]);heading._toc=True
    story.extend([PageBreak(),heading])
    story.extend(pdf_blocks(sources_md,toc=False,skip_title=True))
    path=ROOT/"RustFlow-Architecture-Review-2026-11-29.pdf"
    ReviewDoc(path).multiBuild(story)
    css="""
    :root{color-scheme:light}*{box-sizing:border-box}body{margin:0;background:#f2f6f7;color:#20343e;font:16px/1.65 system-ui,-apple-system,sans-serif}
    header{background:#123d47;color:white;padding:38px max(24px,calc((100% - 1080px)/2))}header p{color:#d4ecef;margin:0}header h1{color:white;margin:0 0 12px;font-size:34px}
    nav{position:sticky;top:0;background:#e6f1f3;padding:12px 24px;border-bottom:1px solid #c7dbdf}nav a{margin-right:24px;font-weight:600}
    main{max-width:1128px;margin:0 auto;background:white;padding:28px 42px 65px}h1,h2,h3{color:#123d47;line-height:1.3;scroll-margin-top:75px}h2{margin-top:45px}h3{margin-top:28px}
    a{color:#087e8b;text-decoration:none}a:hover{text-decoration:underline}.table-wrap{overflow:auto;margin:22px 0}table{border-collapse:collapse;width:100%;font-size:14px;line-height:1.5}
    th{background:#123d47;color:white;text-align:left}td,th{padding:11px 13px;vertical-align:top;border-bottom:1px solid #d7e4e8}tr:nth-child(2n+1) td{background:#edf4f6}
    pre{overflow:auto;background:#edf4f6;padding:18px;border-left:3px solid #087e8b}code{font:13px/1.6 ui-monospace,monospace}.bullet{padding-left:14px;margin:7px 0}
    section+section{border-top:3px solid #d9e8eb;margin-top:60px;padding-top:30px}@media(max-width:700px){main{padding:20px}header{padding:24px}header h1{font-size:26px}}
    @media print{body{background:white}nav{display:none}main{padding:0}a{color:inherit}table{font-size:10px}}
    """
    sections=['<section id="plan">'+html_blocks(main_md,"p")+"</section>",'<section id="protocols">'+html_blocks(protocol_md,"t")+"</section>",'<section id="workflow">'+html_blocks(workflow_md,"w")+"</section>",'<section id="placement">'+html_blocks(placement_md,"v")+"</section>",'<section id="sources">'+html_blocks(sources_md,"s")+"</section>"]
    doc='<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>RustFlow architecture review</title><style>'+css+'</style><header><h1>RustFlow architecture review</h1><p>Proposed revision 3.2 · 29 November 2026</p></header><nav><a href="#plan">Revised plan</a><a href="#protocols">Protocols</a><a href="#workflow">Worked example</a><a href="#placement">Worker task policies</a><a href="#sources">Sources</a></nav><main>'+"\n".join(sections)+"</main></html>"
    (ROOT/"RustFlow-Architecture-Review.html").write_text(doc)
    print(json.dumps({"pdf":str(path),"pdf_bytes":path.stat().st_size,"html_bytes":len(doc.encode()),"main_words":len(main_md.split())},indent=2))

if __name__=="__main__": main()
