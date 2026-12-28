"""Write a local-only, shareable summary of a copied 1.18.1 evidence pair."""
import argparse
from datetime import datetime, timezone
from html import escape
import json
from pathlib import Path
import tempfile

from reportlab.pdfgen.canvas import Canvas
from reportlab.lib.colors import HexColor

from evidence import analyze, GIB, VERSION

INK, BLUE, MUTED = "#122540", "#1461ad", "#48607a"
COLORS = ("#006fa6", "#00836f", "#a4480d")
VERDICTS = {"PASS": ("#006854", 0), "FAIL": ("#b52936", 1), "INCONCLUSIVE": ("#934200", 2)}


def stamp(t):
    return datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def lines(report):
    if "nodes" not in report:
        return
    r = report["totals"]
    yield "Campaign", [
        f'Run {report["run"]}    /    {r["elapsed_seconds"]:,.1f} s    /    {r["cycles"]:,} cycles',
        f'Committed {r["records"]:,}    Verified {r["verified_records"]:,}    Recovered {r["recovered_records"]:,}',
        f'Aborted records {r["aborted_records"]:,}    Mismatches {r["mismatches"]}    Rebalances {r["rebalances"]:,}',
        f'Controller changes {r["controller_failovers"]}    Broker restarts {r["broker_restarts"]}    TLS rotations {r["tls_rotations"]}',
        f'Auth failures {r["authentication_failures"]}    Quota rejections {r["quota_rejected"]}    Reservations {r["quota_reservations"]:,}',
        f'Full restart confirmed {stamp(report["restart_time"])} UTC. Observation window: {report["restart_window_s"]:.1f} s.',
        'Window includes sampling and orchestration. It is not a measured outage or recovery SLA.'
    ]
    yield "Tenant ledger", [
        "ID     Verified    Recovered    Aborted      Last offset      Offset CRC32C",
        *(f'{x["tenant"]:>2} {x["verified"]:>12,} {x["recovered"]:>12,} {x["aborted"]:>10,}'
          f' {x["last_offset"]:>16,}       {x["offsets_crc32c"]:08x}' for x in report["ledgers"])
    ]
    yield "Resources by broker", [
        "ID    Peak heap      Peak data    Min free   Restarts   Rising heap floor",
        *(f'{n:>2} {x["peak_heap"]/GIB:>10.2f} GiB {x["peak_data"]/GIB:>9.2f} GiB'
          f' {x["min_free"]/GIB:>7.2f} GiB {x["restarts"]:>6}        {"REVIEW" if x["growth"] else "-"}'
          for n, x in report["nodes"].items()),
        "Restarts include the final cluster restart. REVIEW is a trend signal, not proof of a leak.",
        "JVM heap is sampled, not total RAM. Missing samples or short JVM lifetimes limit detection."
    ]


def charts(nodes):
    start = min(n["points"][0][0] for n in nodes.values())
    end = max(n["points"][-1][0] for n in nodes.values())
    for i, title in enumerate(("Used heap", "Data volume", "Free disk"), start=1):
        peak = max(p[i] for n in nodes.values() for p in n["points"])
        paths = []
        for color, node in zip(COLORS, nodes.values()):
            segments = []
            previous = None
            for point in node["points"]:
                if not previous or point[-1] != previous[-1] or point[0]-previous[0] > 300:
                    segments.append([])
                x = 500*(point[0]-start)/(end-start)
                y = 116*point[i]/peak
                segments[-1].append((x, y))
                previous = point
            paths.extend((color, segment) for segment in segments)
        label = f"{title}  /  0 - {peak/GIB:.3g} GiB   |   0 - {(end-start)/3600:.2f} h"
        yield label, paths


def timeline(report):
    return [f'{stamp(e["time"])}    broker {e["previous"]}  ->  broker {e["replacement"]}'
            for e in report["elections"]]


def html_report(report, path):
    verdict = report["verdict"]
    color = VERDICTS[verdict][0]
    with path.open("w", encoding="utf-8") as out:
        out.write(f"""<!doctype html><html lang="en"><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'">
<title>Cascade {VERSION} | Soak report</title>
<style>body{{margin:3rem auto;padding:0 1rem;max-width:850px;font:16px/1.5 system-ui;color:{INK}}}
h2{{border-top:1px solid #ccdbea;padding-top:1rem;color:{BLUE}}}pre{{overflow:auto;line-height:1.75}}
svg{{width:100%;border-bottom:1px solid #ccdbea}}figure{{margin:2rem 0;break-inside:avoid}}
</style><body><strong>CASCADE / {VERSION} / AWS CLUSTER</strong>
<h1 style="color:{color}">{verdict}</h1><p>{escape(report["reason"])}</p>""")
        for title, rows in lines(report):
            out.write(f"<h2>{title}</h2><pre>{escape(chr(10).join(rows))}</pre>")
        if "nodes" in report:
            for n, shade in enumerate(COLORS, start=1):
                out.write(f'<strong style="color:{shade}">Broker {n} &nbsp; </strong>')
            for label, paths in charts(report["nodes"]):
                out.write(f'<figure><figcaption>{label}</figcaption><svg role="img" aria-label="{label}" viewBox="-1 -1 502 118">')
                for shade, points in paths:
                    coords = " ".join(f"{x:.2f},{116-y:.2f}" for x, y in points)
                    out.write(f'<polyline points="{coords}" fill="none" stroke="{shade}" stroke-width="1"/>')
                    x, y = points[-1]
                    out.write(f'<circle cx="{x:.2f}" cy="{116-y:.2f}" r="1" fill="{shade}"/>')
                out.write("</svg></figure>")
            out.write("<h2>Controller changes / UTC</h2><pre>" + "\n".join(timeline(report)) + "</pre>")
            out.write(f'<pre>Archive SHA-256: {report["sha256"]}</pre>')
        out.write("</body></html>")


def pdf_report(report, path):
    pdf = Canvas(str(path), pagesize=(595, 842))
    pdf.setTitle(f"Cascade {VERSION} / AWS soak")
    verdict = report["verdict"]

    def text(x, y, label, size=10, color=INK, font="Helvetica"):
        pdf.setFillColor(HexColor(color))
        pdf.setFont(font, min(size, 525/len(label)/.61) if font == "Courier" else size)
        pdf.drawString(x, y, label)

    def header():
        text(36, 795, f"CASCADE    /    {VERSION}    /    AWS CLUSTER", 11, BLUE, "Helvetica-Bold")
        text(36, 28, "Offline archive review    /    Not a production certification", 9, MUTED)
        text(526, 28, str(pdf.getPageNumber()), 9, MUTED)

    header()
    text(36, 745, verdict, 28, VERDICTS[verdict][0], "Helvetica-Bold")
    text(36, 720, report["reason"], 12)
    y = 677
    for title, rows in lines(report):
        text(36, y, title, 15, BLUE, "Helvetica-Bold")
        y -= 25
        for line in rows:
            text(36, y, line, 9.5, font="Courier")
            y -= 17
        y -= 18
    if "nodes" in report:
        text(36, 75, "Archive SHA-256: " + report["sha256"], 9, MUTED, "Courier")
        pdf.showPage()
        header()
        for i, shade in enumerate(COLORS):
            text(36+i*110, 747, f"Broker {i+1}", 12, shade, "Helvetica-Bold")
        for i, (label, paths) in enumerate(charts(report["nodes"])):
            base = 553-215*i
            text(36, base+139, label, 13, BLUE)
            pdf.setStrokeColor(HexColor("#ccdbea"))
            pdf.rect(40, base, 500, 116)
            for shade, points in paths:
                pdf.setStrokeColor(HexColor(shade))
                p = pdf.beginPath()
                for j, (x, y) in enumerate(points):
                    (p.lineTo if j else p.moveTo)(40+x, base+y)
                pdf.drawPath(p)
                pdf.circle(40+x, base+y, 0.6)
        for i, line in enumerate(timeline(report)):
            if not i % 38:
                pdf.showPage()
                header()
                text(36, 748, "Controller changes / UTC", 15, BLUE)
            text(36, 715-i%38*17, line, 10, font="Courier")
    pdf.save()


def main(argv=None):
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("folder", type=Path)
    cli.add_argument("--smoke", type=Path)
    cli.add_argument("--out", type=Path, required=True)
    args = cli.parse_args(argv)
    if args.out.exists() or args.out.is_symlink():
        print("Use a new report directory")
        return 2
    report = analyze(args.folder, args.smoke)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=args.out.parent) as tmp:
        stage = Path(tmp)
        html_report(report, stage/"report.html")
        pdf_report(report, stage/"report.pdf")
        (stage/"summary.json").write_text(json.dumps(report, allow_nan=False)+"\n", encoding="utf-8")
        stage.rename(args.out)
    print(report["verdict"], report["reason"])
    return VERDICTS[report["verdict"]][1]


if __name__ == "__main__":
    raise SystemExit(main())
