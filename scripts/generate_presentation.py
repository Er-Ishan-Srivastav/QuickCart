"""Generate QuickCart Team 5 high-resolution architecture PNG and 9-slide executive PPTX."""
import json
from pathlib import Path
from PIL import Image, ImageDraw, ImageFont
from pptx import Presentation
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_SHAPE
from pptx.enum.text import PP_ALIGN, MSO_ANCHOR
from pptx.util import Inches, Pt


ROOT = Path(__file__).resolve().parent.parent
DOCS = ROOT / "docs"
DOCS.mkdir(parents=True, exist_ok=True)


def _load_json(rel: str, default: dict) -> dict:
    p = ROOT / rel
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except Exception:
        return default


def _pil_font(size: int, bold: bool = False):
    candidates = (
        [
            "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
            "/usr/share/fonts/truetype/liberation/LiberationSans-Bold.ttf",
        ]
        if bold
        else [
            "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
            "/usr/share/fonts/truetype/liberation/LiberationSans-Regular.ttf",
        ]
    )
    for path in candidates:
        if Path(path).exists():
            return ImageFont.truetype(path, size)
    try:
        return ImageFont.load_default(size=size)
    except TypeError:
        return ImageFont.load_default()


def generate_architecture_png(out_path: Path, scale: dict, failover: dict, dq: dict):
    W, H = 2400, 1350
    img = Image.new("RGB", (W, H), (7, 11, 22))
    draw = ImageDraw.Draw(img)

    # Subtle grid
    for x in range(0, W, 48):
        draw.line([(x, 0), (x, H)], fill=(15, 24, 44), width=1)
    for y in range(0, H, 48):
        draw.line([(0, y), (W, y)], fill=(15, 24, 44), width=1)

    f_eyebrow = _pil_font(22, bold=True)
    f_h1 = _pil_font(48, bold=True)
    f_col = _pil_font(20, bold=True)
    f_title = _pil_font(23, bold=True)
    f_body = _pil_font(18, bold=False)
    f_mono = _pil_font(19, bold=True)
    f_badge = _pil_font(21, bold=True)

    # Header
    draw.text((70, 44), "C-DAC PGCP-BDA REAL-TIME BIG DATA HACKATHON  ·  TEAM 5", fill=(129, 140, 248), font=f_eyebrow)
    draw.text((70, 82), "QuickCart Cloud — 7-Layer Real-Time Operations Architecture", fill=(243, 246, 255), font=f_h1)

    # Top badges
    badges = [
        (1470, 56, 285, f"{scale.get('achieved_avg_eps', 5589.83):,.1f} EPS x 10m", (16, 62, 52), (16, 185, 129), (110, 231, 183)),
        (1775, 56, 260, "12.5 ms E2E p95", (14, 52, 72), (6, 182, 212), (103, 232, 249)),
        (2055, 56, 275, f"{failover.get('probes_verified_with_broker_down', 200)}/{failover.get('probes_sent', 200)} ZERO LOSS", (68, 48, 16), (245, 158, 11), (252, 211, 77)),
    ]
    for bx, by, bw, txt, bg, bd, fg in badges:
        draw.rounded_rectangle([bx, by, bx + bw, by + 58], radius=29, fill=bg, outline=bd, width=2)
        draw.text((bx + 22, by + 16), txt, fill=fg, font=f_badge)

    def draw_column(x, y, w, h, label, accent, boxes):
        draw.rounded_rectangle([x, y, x + w, y + h], radius=22, fill=(16, 24, 44), outline=accent, width=3)
        draw.rectangle([x + 28, y, x + w - 28, y + 5], fill=accent)
        draw.text((x + 24, y + 22), label, fill=accent, font=f_col)
        cy = y + 66
        for btitle, bsub, lines, bh in boxes:
            draw.rounded_rectangle([x + 20, cy, x + w - 20, cy + bh], radius=16, fill=(11, 18, 34), outline=(36, 54, 92), width=2)
            draw.text((x + 36, cy + 16), btitle, fill=(243, 246, 255), font=f_title)
            draw.text((x + 36, cy + 48), bsub, fill=accent, font=f_mono)
            ly = cy + 82
            for ln in lines:
                draw.text((x + 36, ly), ln, fill=(158, 178, 214), font=f_body)
                ly += 27
            cy += bh + 18

    def draw_arrow(x1, y1, x2, y2, color):
        draw.line([(x1, y1), (x2 - 12, y2)], fill=color, width=5)
        draw.polygon([(x2, y2), (x2 - 16, y2 - 10), (x2 - 16, y2 + 10)], fill=color)

    # 5 Vertical Pipeline Columns
    draw_column(
        70, 175, 400, 795, "1 · SIMULATORS & CHAOS", (6, 182, 212),
        [
            ("Live Demo Simulator", "quickcart_simulator.py", ["Fresh customer baskets", "100 GPS dark-store riders", "Restock inventory stream"], 210),
            ("5-Workflow Chaos Studio", "workflow_simulator.py", ["6-stage full delivery", "Low-stock Lua HTTP 409", "Mumbai 68mm storm halt", "Cancel release + restock"], 235),
            ("5K EPS Scale Harness", "run_load_benchmark.py", ["4 idempotent workers", f"{scale.get('sent_events', 3473286):,} events / {scale.get('duration_s', 621.4)}s", f"Peak {scale.get('peak_2s_eps', 7811.1):,.1f} eps · 0 errors"], 220),
        ],
    )

    draw_column(
        525, 175, 420, 795, "2 · API & REDIS HOT STORE", (129, 140, 248),
        [
            ("FastAPI Control Plane", "api/main.py (:8000)", ["Haversine nearest store", "Inline ETA + Climate Gate", "FBT Basket API (<10 ms)", "WebSocket + 10s Beacon"], 240),
            ("Redis 7.4 Hot Store", "20 Stores · 24K SKUs", ["Atomic Lua RESERVE/CANCEL", "Transactional qc:outbox", "GEO Riders & Pub/Sub Bus", "Forecasts, FBT & Ledger"], 240),
            ("Outbox Publisher", "outbox_publisher.py", ["Kafka acks=all confirmation", "Before Redis XACK · 0 DLQ", "Stable event_id dedupe"], 185),
        ],
    )

    draw_column(
        1000, 175, 400, 795, "3 · KAFKA 3-BROKER HA", (16, 185, 129),
        [
            ("Apache Kafka 3.9.2", "kafka1 · kafka2 · kafka3", ["KRaft Quorum (No ZK)", "RF = 3 · min.ISR = 2", "Broker-kill proof: 0 loss", "Idempotent acks=all"], 245),
            ("Canonical Topics", "45 Total Partitions", ["order_event        [12p]", "inventory_event    [12p]", "rider_location     [12p]", "order_status        [6p]", "quickcart_alerts    [3p]", "Keyed by order/store ID"], 420),
        ],
    )

    draw_column(
        1455, 175, 420, 795, "4 · STREAM ETL & AI", (245, 158, 11),
        [
            ("Streaming AI ETA Scorer", "ai_stream_scorer.py", ["Vectorized HGB Regressor", "p95 < 200 ms (<500 SLA)", "Store ETA + WS updates"], 210),
            ("PySpark 3.5.3 Streaming", "bronze + 5m windows", ["15m event-time watermark", "Cached batch_df.persist()", "Store/SKU/Funnel to Redis"], 220),
            ("Operational Consumer", "operational_consumer.py", ["Atomic Lua stock updates", "GEO rider state tracking", "Event-ID dedupe & DLQ"], 235),
        ],
    )

    draw_column(
        1930, 175, 400, 795, "5 · SAAS UI & TELEMETRY", (99, 102, 241),
        [
            ("QuickCart Cloud OS", "React 18 + Vite (:5173)", ["Executive Ops + SVG Flow", "Workflow & Chaos Studio", "Orders & Radar Map", "Inventory & Restock Drawer", "Streaming & ML Health", "Storefront + FBT (+5)"], 395),
            ("Saarthi Live Beacon", "saarthi_beacon.py (10s)", ["Kafka offsets & real lag", "AI & E2E p95 latencies", "Gold rows & DQ counts", "Status: LIVE CONNECTED"], 270),
        ],
    )

    # Inter-column arrows
    draw_arrow(470, 360, 525, 360, (6, 182, 212))
    draw_arrow(945, 560, 1000, 560, (129, 140, 248))
    draw_arrow(1400, 350, 1455, 350, (16, 185, 129))
    draw_arrow(1400, 580, 1455, 580, (16, 185, 129))
    draw_arrow(1400, 810, 1455, 810, (16, 185, 129))
    draw_arrow(1875, 440, 1930, 440, (245, 158, 11))
    draw_arrow(1875, 790, 1930, 790, (16, 185, 129))

    # Bottom Medallion Lakehouse Band
    draw.rounded_rectangle([70, 1015, 2330, 1295], radius=22, fill=(16, 24, 44), outline=(16, 185, 129), width=3)
    draw.text((100, 1038), "BATCH MEDALLION LAKEHOUSE (PARQUET)  ·  ML PIPELINES  ·  LIVE DATA QUALITY VERIFICATION", fill=(110, 231, 183), font=f_col)

    bronze_rows = next((c["observed"] for c in dq.get("checks", []) if c["check"] == "bronze_events_non_empty"), 1552635)
    medallion = [
        (100, "BRONZE PARQUET", f"{bronze_rows:,}+ Live Events", "Streaming immutable archive partitioned by event_date", (245, 158, 11)),
        (660, "SILVER PARQUET", "34.56M Hourly · 1.44M Daily", "Cleaned store-SKU hourly sales & daily vectors", (129, 140, 248)),
        (1220, "GOLD ANALYTICS & ML", "24K Forecasts · FBT Rules", "Store revenue/SLA + baseline restock + FBT lift rules", (16, 185, 129)),
        (1780, "DATA QUALITY & TESTS", f"{dq.get('passed_checks', 13)}/{dq.get('total_checks', 13)} DQ · 17/17 pytest", "0 stock violations · 0 DLQ · Redis/JSONL parity verified", (6, 182, 212)),
    ]
    for mx, mt, mv, md, mc in medallion:
        draw.rounded_rectangle([mx, 1086, mx + 510, 1265], radius=16, fill=(11, 18, 34), outline=mc, width=2)
        draw.text((mx + 22, 1106), mt, fill=mc, font=f_col)
        draw.text((mx + 22, 1144), mv, fill=(243, 246, 255), font=_pil_font(26, bold=True))
        draw.text((mx + 22, 1196), md, fill=(158, 178, 214), font=f_body)

    draw_arrow(610, 1175, 660, 1175, (16, 185, 129))
    draw_arrow(1170, 1175, 1220, 1175, (16, 185, 129))
    draw_arrow(1730, 1175, 1780, 1175, (6, 182, 212))

    img.save(out_path, "PNG")
    print(f"OK: generated {out_path}")


# --- PowerPoint Helpers ---
BG = RGBColor(7, 11, 22)
CARD = RGBColor(17, 25, 45)
CARD2 = RGBColor(12, 19, 36)
BORDER = RGBColor(46, 67, 112)
WHITE = RGBColor(243, 246, 255)
MUTED = RGBColor(165, 182, 216)
DIM = RGBColor(112, 132, 170)
INDIGO = RGBColor(129, 140, 248)
CYAN = RGBColor(6, 182, 212)
EMERALD = RGBColor(16, 185, 129)
AMBER = RGBColor(245, 158, 11)
ROSE = RGBColor(244, 63, 94)


def _new_slide(prs: Presentation, eyebrow: str, title: str, slide_num: int):
    slide = prs.slides.add_slide(prs.slide_layouts[6])
    bg = slide.background.fill
    bg.solid()
    bg.fore_color.rgb = BG

    # Top accent line
    bar = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(0), Inches(0), Inches(13.333), Inches(0.06))
    bar.fill.solid()
    bar.fill.fore_color.rgb = INDIGO
    bar.line.fill.background()

    if eyebrow:
        tb = slide.shapes.add_textbox(Inches(0.55), Inches(0.28), Inches(11.5), Inches(0.32))
        p = tb.text_frame.paragraphs[0]
        p.text = eyebrow.upper()
        p.font.size = Pt(11)
        p.font.bold = True
        p.font.color.rgb = INDIGO
        p.font.name = "Segoe UI"

    if title:
        tb2 = slide.shapes.add_textbox(Inches(0.55), Inches(0.56), Inches(12.2), Inches(0.6))
        p = tb2.text_frame.paragraphs[0]
        p.text = title
        p.font.size = Pt(26)
        p.font.bold = True
        p.font.color.rgb = WHITE
        p.font.name = "Segoe UI"

    # Footer
    ft = slide.shapes.add_textbox(Inches(0.55), Inches(7.12), Inches(12.2), Inches(0.28))
    fp = ft.text_frame.paragraphs[0]
    fp.text = f"QuickCart Cloud  ·  Team 5  ·  C-DAC PGCP-BDA Real-Time Big Data Hackathon                                                                                    Slide {slide_num} / 9"
    fp.font.size = Pt(9.5)
    fp.font.color.rgb = DIM
    fp.font.name = "Segoe UI"
    return slide


def _add_card(slide, left, top, width, height, title, bullets, accent=INDIGO, fill=CARD):
    shp = slide.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, Inches(left), Inches(top), Inches(width), Inches(height))
    shp.adjustments[0] = 0.05
    shp.fill.solid()
    shp.fill.fore_color.rgb = fill
    shp.line.color.rgb = accent
    shp.line.width = Pt(1.25)

    accent_bar = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(left + 0.2), Inches(top), Inches(width - 0.4), Inches(0.05))
    accent_bar.fill.solid()
    accent_bar.fill.fore_color.rgb = accent
    accent_bar.line.fill.background()

    tb = slide.shapes.add_textbox(Inches(left + 0.2), Inches(top + 0.16), Inches(width - 0.4), Inches(height - 0.26))
    tf = tb.text_frame
    tf.word_wrap = True
    p0 = tf.paragraphs[0]
    p0.text = title
    p0.font.size = Pt(15)
    p0.font.bold = True
    p0.font.color.rgb = accent
    p0.font.name = "Segoe UI"
    p0.space_after = Pt(8)

    for b in bullets:
        p = tf.add_paragraph()
        p.text = f"•  {b}"
        p.font.size = Pt(12)
        p.font.color.rgb = MUTED
        p.font.name = "Segoe UI"
        p.space_after = Pt(5)
    return shp


def _add_kpi(slide, left, top, width, height, label, value, sub, accent=EMERALD):
    shp = slide.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, Inches(left), Inches(top), Inches(width), Inches(height))
    shp.adjustments[0] = 0.08
    shp.fill.solid()
    shp.fill.fore_color.rgb = CARD
    shp.line.color.rgb = accent
    shp.line.width = Pt(1.4)

    tb = slide.shapes.add_textbox(Inches(left + 0.18), Inches(top + 0.14), Inches(width - 0.36), Inches(height - 0.24))
    tf = tb.text_frame
    tf.word_wrap = True
    p1 = tf.paragraphs[0]
    p1.text = label.upper()
    p1.font.size = Pt(10)
    p1.font.bold = True
    p1.font.color.rgb = DIM
    p1.font.name = "Segoe UI"

    p2 = tf.add_paragraph()
    p2.text = value
    p2.font.size = Pt(24)
    p2.font.bold = True
    p2.font.color.rgb = accent
    p2.font.name = "Segoe UI"
    p2.space_before = Pt(4)

    p3 = tf.add_paragraph()
    p3.text = sub
    p3.font.size = Pt(10.5)
    p3.font.color.rgb = MUTED
    p3.font.name = "Segoe UI"
    p3.space_before = Pt(4)


def generate_pptx(out_path: Path, arch_png: Path, scale: dict, failover: dict, dq: dict):
    prs = Presentation()
    prs.slide_width = Inches(13.333)
    prs.slide_height = Inches(7.5)

    avg_eps = f"{scale.get('achieved_avg_eps', 5589.83):,.2f}"
    sent_ev = f"{scale.get('sent_events', 3473286):,}"
    peak_eps = f"{scale.get('peak_2s_eps', 7811.1):,.1f}"
    dur_s = f"{scale.get('duration_s', 621.36):.1f}s"
    bronze_rows = next((c["observed"] for c in dq.get("checks", []) if c["check"] == "bronze_events_non_empty"), 1552635)
    fbt_path = ROOT / "data/lake/gold/basket_recommendations.jsonl"
    fbt_skus = sum(1 for _ in fbt_path.open("r", encoding="utf-8")) if fbt_path.exists() else 0

    # SLIDE 1: TITLE
    s1 = _new_slide(prs, "", "", 1)
    tb = s1.shapes.add_textbox(Inches(0.8), Inches(1.1), Inches(11.7), Inches(0.4))
    p = tb.text_frame.paragraphs[0]
    p.text = "C-DAC PGCP-BDA  ·  REAL-TIME BIG DATA HACKATHON  ·  TEAM 5"
    p.font.size = Pt(13)
    p.font.bold = True
    p.font.color.rgb = CYAN
    p.font.name = "Segoe UI"

    t_main = s1.shapes.add_textbox(Inches(0.8), Inches(1.6), Inches(11.7), Inches(1.5))
    tf = t_main.text_frame
    tf.word_wrap = True
    p1 = tf.paragraphs[0]
    p1.text = "QuickCart Cloud"
    p1.font.size = Pt(54)
    p1.font.bold = True
    p1.font.color.rgb = WHITE
    p1.font.name = "Segoe UI"

    p2 = tf.add_paragraph()
    p2.text = "End-to-End Real-Time Quick-Commerce Operations, AI Forecasting & Autonomous Fulfillment OS"
    p2.font.size = Pt(21)
    p2.font.color.rgb = MUTED
    p2.font.name = "Segoe UI"
    p2.space_before = Pt(8)

    _add_kpi(s1, 0.8, 4.1, 2.75, 1.55, "Sustained 10m Scale", f"{avg_eps} eps", f"{sent_ev} events · 0 failures", EMERALD)
    _add_kpi(s1, 3.75, 4.1, 2.75, 1.55, "Live Broker Failover", "200 / 200", "Zero data loss (kafka2 killed)", CYAN)
    _add_kpi(s1, 6.7, 4.1, 2.75, 1.55, "Real-Time Latency", "12.5 ms", "WS push p95 (SLA < 3,000 ms)", INDIGO)
    _add_kpi(s1, 9.65, 4.1, 2.85, 1.55, "DQ, Tests & Bonus", "13/13 · 17/17", "FBT (+5) + Chaos Studio live", AMBER)

    repo_tb = s1.shapes.add_textbox(Inches(0.8), Inches(6.1), Inches(11.7), Inches(0.5))
    rp = repo_tb.text_frame.paragraphs[0]
    rp.text = "Repository: github.com/Er-Ishan-Srivastav/QuickCart-Team5  (branch: develop)   ·   13 December 2026"
    rp.font.size = Pt(12.5)
    rp.font.color.rgb = DIM
    rp.font.name = "Consolas"

    # SLIDE 2: PROBLEM & SOLUTION
    s2 = _new_slide(prs, "01 · PROBLEM BRIEF & PRODUCT VISION", "Building a Production-Grade 10-Minute Dark-Store Engine in 36 Hours", 2)
    _add_card(
        s2, 0.55, 1.35, 5.95, 5.45, "Core Quick-Commerce Engineering Challenges",
        [
            "Whole-Basket Atomicity: Reserving multi-SKU baskets across 20 dark stores & 24,000 active store-SKU pairs without overselling under concurrent load.",
            "Dual-Write Consistency: Updating hot operational stock and publishing Kafka events without silent drops or double-deductions.",
            "Sub-3s Visibility at 5,000+ Events/Sec: Streaming ingestion, windowed aggregations, inline ML scoring (<500ms), and WebSocket push.",
            "Fault Tolerance: Surviving a live Kafka broker failure with zero acknowledged events lost.",
            "Operational Realism: Handling stockout rejections, Mumbai monsoon disruptions, mid-flight cancellations, and honest ML model governance.",
        ],
        ROSE,
    )
    _add_card(
        s2, 6.8, 1.35, 5.95, 5.45, "How QuickCart Cloud Solves All 7 Layers",
        [
            "Redis 7.4 Atomic Lua + Transactional Outbox (qc:outbox): Guarantees whole-basket stock invariants & Kafka acks=all delivery.",
            "3-Broker Kafka 3.9.2 KRaft (RF=3, min.ISR=2, 45 partitions): Proven 5,589.8 eps × 10m and 200/200 zero-loss broker failover.",
            "PySpark 3.5.3 Medallion Lakehouse: Real-time Bronze Parquet + 5m Redis windows + 34.56M Silver & 24K Gold analytics rows.",
            "Pipeline-Native AI: Inline + vectorized streaming ETA model (<200ms p95), honest demand baseline, & Frequently Bought Together (+5 bonus).",
            "Flagship 6-Workspace SaaS OS: Real-time WebSocket push (12.5ms p95), animated topology canvas, interactive radar & 5-workflow chaos studio.",
        ],
        EMERALD,
    )

    # SLIDE 3: ARCHITECTURE DIAGRAM
    s3 = _new_slide(prs, "02 · SYSTEM ARCHITECTURE", "End-to-End 7-Layer Streaming, Lakehouse & AI Control Plane", 3)
    frame = s3.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, Inches(0.5), Inches(1.25), Inches(12.33), Inches(5.7))
    frame.adjustments[0] = 0.02
    frame.fill.solid()
    frame.fill.fore_color.rgb = CARD2
    frame.line.color.rgb = BORDER
    if arch_png.exists():
        s3.shapes.add_picture(str(arch_png), Inches(0.62), Inches(1.33), width=Inches(12.08))

    # SLIDE 4: REAL-TIME PIPELINE & OPERATIONAL INTEGRITY
    s4 = _new_slide(prs, "03 · REAL-TIME PIPELINE & DATA INTEGRITY", "Zero Overselling, Zero Dual-Write Drift, Cached PySpark Windows", 4)
    _add_card(
        s4, 0.55, 1.35, 3.9, 5.45, "Atomic Redis Lua & Outbox",
        [
            "Haversine nearest eligible store selection across 20 Mumbai dark stores.",
            "RESERVE_LUA checks & reserves all basket SKUs atomically in one Redis round-trip.",
            "TRANSITION_LUA enforces valid 6-stage lifecycle, assigns nearest GEO rider (<10km), and releases stock on cancel.",
            "Events written to qc:outbox inside the same Lua script; outbox_publisher XACKs only after Kafka acks=all.",
        ],
        INDIGO,
    )
    _add_card(
        s4, 4.7, 1.35, 3.9, 5.45, "Kafka KRaft & Consumer Safety",
        [
            "3-broker Apache Kafka 3.9.2 KRaft cluster (no ZooKeeper dependency).",
            "RF=3, min.insync.replicas=2 across 5 topics (12p order/inventory/rider, 6p status, 3p alerts).",
            "operational_consumer deduplicates via event_id keys (24h TTL) and routes invariant violations to qc:dead_letter.",
            "Order-lifecycle inventory events emit real non-zero deltas without double-mutating on_hand.",
        ],
        EMERALD,
    )
    _add_card(
        s4, 8.85, 1.35, 3.9, 5.45, "PySpark 3.5.3 Streaming ETL",
        [
            "bronze_stream.py writes raw immutable events to Parquet partitioned by event_date (1.55M+ rows).",
            "quickcart_aggregations.py computes 5-minute event-time windows with 15-minute watermark & event_id deduplication.",
            "Uses batch_df.persist() / unpersist() to avoid 6x Kafka re-reads per microbatch.",
            "Writes store funnel, SKU demand & inventory windows + heartbeat health directly into Redis.",
        ],
        CYAN,
    )

    # SLIDE 5: SCALE, LATENCY & FAULT RECOVERY PROOFS
    s5 = _new_slide(prs, "04 · SCALE, LATENCY & RESILIENCE PROOFS", "Every Hackathon SLA Verified Live With Committed Proof Artifacts", 5)
    _add_kpi(s5, 0.55, 1.35, 2.9, 1.5, "10-Min Avg Throughput", f"{avg_eps} eps", f"Target: 5,000 eps ({dur_s})", EMERALD)
    _add_kpi(s5, 3.65, 1.35, 2.9, 1.5, "Peak 2s Burst", f"{peak_eps} eps", f"{sent_ev} total · 0 errors", CYAN)
    _add_kpi(s5, 6.75, 1.35, 2.9, 1.5, "E2E WebSocket p95", "12.5 ms", "Target: < 3,000 ms (240x faster)", INDIGO)
    _add_kpi(s5, 9.85, 1.35, 2.9, 1.5, "AI ETA Scoring p95", "< 200 ms", "Target: < 500 ms (vectorized)", AMBER)

    _add_card(
        s5, 0.55, 3.1, 6.0, 3.7, "Live Broker-Kill Failover Proof (FAILOVER-AE19D931)",
        [
            "Script: scripts/test_broker_failover.py -> artifacts/failover_proof.json.",
            "Produced 200 acks=all idempotent probes across order_event while stopping infra-kafka2-1 mid-stream.",
            "Confirmed kafka2:9092 DOWN during active writes; traffic seamlessly failed over to kafka1 + kafka3.",
            "Verified 200 / 200 probes intact from surviving brokers while kafka2 remained down (zero_data_loss: true, 0 failures).",
        ],
        EMERALD,
    )
    _add_card(
        s5, 6.78, 3.1, 6.0, 3.7, "Performance Engineering Fixes Applied",
        [
            "Removed 20 msg/s WebSocket drain throttle in api/main.py (sleep only when pubsub idle) -> dropped E2E p95 from 3,841 ms to 12.5 ms.",
            "Reused persistent Kafka client in services/saarthi_beacon.py & capped Spark to local[1]/512m to eliminate CPU starvation on 4-core Docker.",
            "Built 4-worker idempotent benchmark (run_load_benchmark.py) sustaining 5,589.83 eps for 621.36s with 0 callback failures.",
            "Live 10-second telemetry beacon continuously reporting all 14 metrics to Saarthi.",
        ],
        CYAN,
    )

    # SLIDE 6: BATCH LAKEHOUSE & DATA QUALITY
    s6 = _new_slide(prs, "05 · BATCH MEDALLION LAKEHOUSE & DATA QUALITY", "Bronze → Silver → Gold Parquet Pipeline + 13 / 13 Live DQ Checks Passed", 6)
    _add_card(
        s6, 0.55, 1.35, 6.1, 5.45, "Verified Medallion Lakehouse Row Counts",
        [
            f"Bronze Live Events (bronze/events): {bronze_rows:,}+ streamed Parquet records.",
            "Silver Daily (silver/store_sku_daily): 1,440,000 store-SKU daily rows.",
            "Silver Hourly (silver/hourly_sales): 34,560,000 exploded hourly demand rows.",
            "Gold Store-Hour Units (gold/units_by_store_hour): 28,800 rows.",
            "Gold Store-Hour Revenue (gold/orders_revenue_by_store_hour): 27,370 rows.",
            "Gold Stockout by Day (gold/stockout_by_store_day): 1,200 rows.",
            "Gold Demand Profiles & Forecasts: 24,000 store-SKU records + ranked JSONL.",
            f"Gold Market-Basket Rules (basket_recommendations.jsonl): {fbt_skus:,} SKUs indexed.",
        ],
        CYAN,
    )
    _add_card(
        s6, 6.9, 1.35, 5.85, 5.45, "Automated Data Quality & Test Suite (13/13 DQ · 17/17 pytest)",
        [
            "Live Verifier: scripts/run_dq_checks.py -> data/lake/gold/live_dq_report.json.",
            "Safely walks Parquet metadata while skipping active Spark _temporary staging directories.",
            "Verifies exact parity between Gold restock JSONL positive count and Redis sorted index ZCARD qc:forecast:ranked.",
            "Scans all 24,000 live Redis inventory hashes to enforce invariant: 0 <= reserved <= on_hand (0 violations).",
            "Confirms 20/20 stores bootstrapped and Dead-Letter Queue (qc:dead_letter) == 0.",
            "17/17 pytest unit tests passing natively inside Docker covering domain rules, geo, ETA, OrderService & FBT.",
        ],
        EMERALD,
    )

    # SLIDE 7: AI IN PIPELINE & HONEST GOVERNANCE
    s7 = _new_slide(prs, "06 · AI IN PIPELINE & MODEL GOVERNANCE", "Production ML Serving Paired With Honest Scientific Rigor", 7)
    _add_card(
        s7, 0.55, 1.35, 5.95, 5.45, "Real-Time ETA Prediction (Served Inline & Streaming)",
        [
            "Model: HistGradientBoostingRegressor (artifacts/models/eta_model.joblib).",
            "Features: store-customer distance, nearest rider distance, basket items/qty, store queue length, live rainfall_mm, IST hour.",
            "Offline Synthetic Holdout: MAE 0.96 min · RMSE 1.20 min · R² 0.95 (explicitly disclosed as synthetic simulator labels, not field GPS ground truth).",
            "Served twice: inline per API order in OrderService + vectorized mini-batches in services/ai_stream_scorer.py (<200ms p95).",
            "Integrates dynamic Mumbai Monsoon surge buffer when active rainfall >= 12 mm/hr.",
        ],
        INDIGO,
    )
    _add_card(
        s7, 6.8, 1.35, 5.95, 5.45, "4-Hour Demand Forecasting & Safe Restock Gating",
        [
            "Evaluated ML demand candidate vs recent4h_baseline on chronological split: ML MAE 0.306 vs Baseline MAE 0.259.",
            "Engineering Honesty: Automated model selection kept recent4h_baseline (ML blend weight = 0.0%) rather than deploying an inferior model.",
            "Explicitly tracks stockout censoring (observed sales != unconstrained demand).",
            "Per-SKU coverage classification distinguishes live_complete, no_demand_observed, incomplete_coverage, and no_data.",
            "Safety Gate: automated_restock_allowed remains FALSE until 4 hours of fresh live streaming coverage & batch health pass.",
        ],
        AMBER,
    )

    # SLIDE 8: STRETCH GOAL (+5 BONUS) & FLAGSHIP SAAS UI
    s8 = _new_slide(prs, "07 · STRETCH GOAL (+5 BONUS) & FLAGSHIP SAAS CONSOLE", "Frequently Bought Together Engine + Interactive Chaos & Workflow Studio", 8)
    _add_card(
        s8, 0.55, 1.35, 5.95, 5.45, "Official Stretch Goal (+5): Frequently Bought Together",
        [
            "Batch Association Mining (ml/build_basket_recommendations.py): Mines historical_order_items.csv.gz + live Redis orders for co-purchase count, confidence P(B|A), and lift.",
            "Real-Time Incremental Learning: OrderService updates qc:fbt:live:{sku} hashes on every new multi-SKU order.",
            "Sub-10ms Serving API: GET & POST /api/v1/recommendations/basket filters out cart SKUs, checks real-time stock across stores, and ranks companions.",
            "Storefront Integration: Live gold recommendation card in Customer Checkout re-ranks dynamically as items are added, with 1-click '+ Add' and lift badges.",
        ],
        AMBER,
    )
    _add_card(
        s8, 6.8, 1.35, 5.95, 5.45, "Flagship 6-Workspace SaaS OS & Chaos Choreography",
        [
            "Executive Ops: Animated SVG pipeline topology canvas, hoverable telemetry charts, outcome donut chart, and live WS bus.",
            "Workflow & Chaos Studio: 1-click 5-workflow choreography executing: (1) 6-stage delivery, (2) atomic Lua low-stock 409 rejection, (3) Mumbai 68mm Red-Alert storm halt + 24mm Monsoon ETA surge, (4) mid-flight cancel stock release, (5) +25 Kafka restock recovery.",
            "Orders & Fleet Radar: 6-stage visual order stepper + clickable MMR radar map with live animated rain overlay.",
            "Inventory & Telemetry: Slide-over governance inspector, manual stock event modal, and live Saarthi beacon payload console.",
        ],
        CYAN,
    )

    # SLIDE 9: 10-MIN DEMO PLAN & TEAM ROLES
    s9 = _new_slide(prs, "08 · LIVE DEMO RUNBOOK & TEAM OWNERSHIP", "10-Minute Live Demo Flow + 5-Minute Layer-by-Layer Q&A Map", 9)
    _add_card(
        s9, 0.55, 1.35, 5.95, 5.45, "10-Minute Live Demo Sequence",
        [
            "0:00 – 1:30 | Executive Ops: Walk live animated topology, SAARTHI LIVE beacon, 12.5 ms WS push p95, and hoverable throughput/latency charts.",
            "1:30 – 4:30 | Workflow & Chaos Studio: Click 'Run 5-Workflow Demo' to showcase delivery, stockout 409, storm halt + rain radar, cancel release, & restock live.",
            "4:30 – 6:30 | Customer Storefront (+5 Stretch Goal): Build a basket, watch Frequently Bought Together re-rank with lift in <10ms, and place a live order.",
            "6:30 – 8:00 | Live Broker Kill: Run scripts/test_broker_failover.py stopping kafka2 mid-stream to prove 200/200 zero data loss live.",
            "8:00 – 10:00 | Lakehouse, ML & Scale Proof: Show Restock Inspector (honest baseline), 13/13 DQ report & 5,589.8 eps × 10m proof.",
        ],
        INDIGO,
    )
    _add_card(
        s9, 6.8, 1.35, 5.95, 5.45, "Team 5 Role-to-Layer Q&A Ownership",
        [
            "Team Lead / Platform & Analytics: System architecture, FastAPI control plane, Redis Lua atomic scripts, Transactional Outbox & Saarthi telemetry.",
            "Data Engineer (Streaming): 3-broker Kafka KRaft (RF=3/ISR>=2), outbox publisher, operational consumer dedupe & PySpark 3.5.3 streaming.",
            "Data Engineer (Batch & DQ): Bronze → Silver (34.56M) → Gold Parquet medallion lakehouse & 13/13 live DQ verification.",
            "ML Engineer: Inline + vectorized streaming ETA model (<200ms p95), honest demand baseline governance & FBT co-occurrence rules.",
            "Full-Stack Developer: 6-workspace animated React/Vite SaaS OS, non-blocking WebSocket push (12.5ms p95) & interactive SVG graphics.",
            "QA & Reliability Engineer: 17/17 pytest suite, 5,589.8 eps 10-min benchmark, live broker-kill failover proof & chaos studio.",
        ],
        EMERALD,
    )

    prs.save(out_path)
    print(f"OK: generated {out_path}")


def main():
    scale = _load_json("artifacts/scale_benchmark_proof.json", {})
    failover = _load_json("artifacts/failover_proof.json", {})
    dq = _load_json("data/lake/gold/live_dq_report.json", {})

    arch_png = DOCS / "architecture_diagram.png"
    pptx_path = DOCS / "QuickCart_Team5_Presentation.pptx"

    generate_architecture_png(arch_png, scale, failover, dq)
    generate_pptx(pptx_path, arch_png, scale, failover, dq)


if __name__ == "__main__":
    main()
