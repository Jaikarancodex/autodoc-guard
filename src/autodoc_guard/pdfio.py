"""Tiny dependency-free PDF writer/reader for the synthetic inspection reports.
Production would use ai_parse_document or a PDF library; the pipeline only needs
text, so the same Bronze/Silver logic applies."""
import re

LABELS = {"report_id": "Report ID", "work_order_id": "Work Order", "vin": "VIN",
          "inspection_date": "Inspection Date", "defect_code": "Defect Code",
          "severity": "Severity", "claim_amount": "Claim Amount"}
_REV = {v: k for k, v in LABELS.items()}


def _esc(s):
    return s.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")


def _unesc(s):
    return re.sub(r"\\(.)", r"\1", s)


def make_pdf(lines):
    content = "BT /F1 11 Tf 50 780 Td 16 TL\n" + "\n".join(f"({_esc(l)}) Tj T*" for l in lines) + "\nET"
    objs = ["<< /Type /Catalog /Pages 2 0 R >>",
            "<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
            "<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 842] /Contents 4 0 R "
            "/Resources << /Font << /F1 5 0 R >> >> >>",
            f"<< /Length {len(content)} >>\nstream\n{content}\nendstream",
            "<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>"]
    out, offs = "%PDF-1.4\n", []
    for i, o in enumerate(objs, 1):
        offs.append(len(out))
        out += f"{i} 0 obj\n{o}\nendobj\n"
    xref = len(out)
    out += f"xref\n0 {len(objs) + 1}\n0000000000 65535 f \n"
    out += "".join(f"{o:010d} 00000 n \n" for o in offs)
    out += f"trailer\n<< /Size {len(objs) + 1} /Root 1 0 R >>\nstartxref\n{xref}\n%%EOF\n"
    return out.encode("latin-1")


def pdf_text(data):
    """Return extracted text, or '' if the file is not a complete readable PDF."""
    if not data.startswith(b"%PDF") or b"%%EOF" not in data[-40:]:
        return ""
    s = data.decode("latin-1")
    return "\n".join(_unesc(x) for x in re.findall(r"\(((?:\\.|[^\\)])*)\) Tj", s))


def report_lines(rec):
    lines = ["AUTOMOTIVE INSPECTION / WARRANTY REPORT (SYNTHETIC SAMPLE)"]
    lines += [f"{LABELS[k]}: {rec[k]}" for k in LABELS if rec.get(k) is not None]
    return lines + ["Notes: synthetic document for hackathon use only."]


def parse_report_text(text):
    rec = {}
    for line in text.split("\n"):
        k, _, v = line.partition(":")
        if k.strip() in _REV:
            rec[_REV[k.strip()]] = v.strip()
    return rec
