"""Generate the animated GIF that explains the technical flow of the demo (Pillow only, no other dependency).

    .venv/bin/python -m streamhouse_retail.flow_gif [--output PATH] [--readme PATH] [--no-readme]

The animation walks through eight steps (generator, Kafka, Flink, data products, Lightning Tables, serving,
Tableflow, Iceberg). Each step is four frames of 500 ms: a data packet travels along the active arrow and the
active boxes pulse. The topology is the real one: Flink writes its data products back to Kafka, and Lightning
Tables and Tableflow are two parallel consumers of that Kafka data.

Numbers shown in the picture are configuration values taken from the project files (7 topics, 4 Flink jobs,
15 s checkpoints, 5 s watermark, ports); none of them is a measured throughput.
"""

from __future__ import annotations

import argparse
import math
import os
from collections.abc import Sequence
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

from streamhouse_retail.errors import StreamhouseError
from streamhouse_retail.logging_utils import get_logger, setup_logging

log = get_logger(__name__)

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_GIF = ROOT / "Docs" / "streamhouse-application-flow.gif"
DEFAULT_README = ROOT / "README.md"

WIDTH, HEIGHT = 1200, 800
FRAME_MS = 500
FRAMES_PER_STEP = 4

Color = tuple[int, int, int]

BG: Color = (13, 17, 23)
PANEL: Color = (22, 27, 34)
BORDER: Color = (48, 54, 61)
TEXT: Color = (230, 237, 243)
MUTED: Color = (139, 148, 158)
DIM: Color = (72, 79, 88)

# One colour per pipeline stage.
C_GEN: Color = (160, 170, 182)
C_KAFKA: Color = (88, 166, 255)
C_FLINK: Color = (240, 136, 62)
C_LIGHTNING: Color = (255, 209, 102)
C_SERVE: Color = (86, 211, 100)
C_TABLEFLOW: Color = (45, 212, 191)
C_ICEBERG: Color = (188, 140, 255)

_FONT_REGULAR = [
    "/System/Library/Fonts/Supplemental/Arial.ttf",
    "/Library/Fonts/Arial.ttf",
    "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
    "/usr/share/fonts/truetype/liberation/LiberationSans-Regular.ttf",
    "/usr/share/fonts/TTF/DejaVuSans.ttf",
    "C:/Windows/Fonts/arial.ttf",
]
_FONT_BOLD = [
    "/System/Library/Fonts/Supplemental/Arial Bold.ttf",
    "/Library/Fonts/Arial Bold.ttf",
    "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
    "/usr/share/fonts/truetype/liberation/LiberationSans-Bold.ttf",
    "/usr/share/fonts/TTF/DejaVuSans-Bold.ttf",
    "C:/Windows/Fonts/arialbd.ttf",
]


@lru_cache(maxsize=None)
def load_font(size: int, bold: bool = False) -> ImageFont.FreeTypeFont | ImageFont.ImageFont:
    """A sans-serif font of the given size: a system TrueType font if one exists, else Pillow's built-in one."""
    for path in _FONT_BOLD if bold else _FONT_REGULAR:
        if os.path.exists(path):
            try:
                return ImageFont.truetype(path, size)
            except OSError:  # unreadable font file: try the next candidate
                continue
    return ImageFont.load_default(size=size)


def text_width(text: str, font: ImageFont.FreeTypeFont | ImageFont.ImageFont) -> float:
    return font.getlength(text)


def fit_font(text: str, size: int, max_width: float, bold: bool = False):
    """Largest font (not above `size`, not below 9) in which `text` fits `max_width`."""
    while size > 9:
        font = load_font(size, bold)
        if text_width(text, font) <= max_width:
            return font
        size -= 1
    return load_font(9, bold)


def wrap_text(text: str, font, max_width: float) -> list[str]:
    """Greedy word wrap; a single word longer than the width stays on its own line."""
    lines: list[str] = []
    current = ""
    for word in text.split():
        candidate = f"{current} {word}".strip()
        if current and text_width(candidate, font) > max_width:
            lines.append(current)
            current = word
        else:
            current = candidate
    if current:
        lines.append(current)
    return lines


def blend(a: Color, b: Color, t: float) -> Color:
    """Linear mix: t = 0 gives `a`, t = 1 gives `b`."""
    t = max(0.0, min(1.0, t))
    return (round(a[0] + (b[0] - a[0]) * t), round(a[1] + (b[1] - a[1]) * t), round(a[2] + (b[2] - a[2]) * t))


def point_on_path(points: Sequence[tuple[float, float]], fraction: float) -> tuple[float, float]:
    """Point at `fraction` (0..1) of the total length of a polyline."""
    if len(points) < 2:
        raise StreamhouseError("a path needs at least two points")
    fraction = max(0.0, min(1.0, fraction))
    lengths = [math.dist(points[i], points[i + 1]) for i in range(len(points) - 1)]
    target = sum(lengths) * fraction
    for i, seg in enumerate(lengths):
        if target <= seg or i == len(lengths) - 1:
            t = 0.0 if seg == 0 else min(1.0, target / seg)
            (x0, y0), (x1, y1) = points[i], points[i + 1]
            return x0 + (x1 - x0) * t, y0 + (y1 - y0) * t
        target -= seg
    return points[-1]  # pragma: no cover - the loop always returns


# --------------------------------------------------------------------------------------------- the pipeline


@dataclass(frozen=True)
class Node:
    key: str
    title: str
    lines: tuple[str, str]
    tag: str
    color: Color
    x: int
    y: int
    w: int = 150
    h: int = 120

    @property
    def center_y(self) -> int:
        return self.y + self.h // 2


COLUMN_X = [20 + i * 202 for i in range(6)]  # six columns of 150 px with 52 px gaps for the arrows
MAIN_Y, TOP_Y, LOW_Y = 250, 130, 370

NODES: dict[str, Node] = {n.key: n for n in (
    Node("gen", "Data generator", ("datagen.py", "seeded simulation"), "JSON", C_GEN, COLUMN_X[0], MAIN_Y),
    Node("kraw", "Kafka", ("raw topics (3)", "KRaft 3.9.0"), "JSON", C_KAFKA, COLUMN_X[1], MAIN_Y),
    Node("flink", "Apache Flink", ("SQL 1.20.1", "4 streaming jobs"), "SQL", C_FLINK, COLUMN_X[2], MAIN_Y),
    Node("kdp", "Kafka", ("data products (4)", "compact / append"), "JSON", C_KAFKA, COLUMN_X[3], MAIN_Y),
    Node("lightning", "Lightning Tables", ("latest row per key", "SQLite / PostgreSQL"), "SQL", C_LIGHTNING,
         COLUMN_X[4], TOP_Y),
    Node("serve", "Query and UI", ("FastAPI :8090", "Streamlit :8501"), "SELECT", C_SERVE, COLUMN_X[5], TOP_Y),
    Node("tableflow", "Tableflow", ("1 Flink job per topic", "Kafka to Iceberg"), "Parquet", C_TABLEFLOW,
         COLUMN_X[4], LOW_Y),
    Node("iceberg", "Apache Iceberg", ("REST catalog :8181", "S3 store :8333"), "Parquet", C_ICEBERG,
         COLUMN_X[5], LOW_Y),
)}


def _edge(src: str, dst: str, elbow_x: int | None = None) -> list[tuple[float, float]]:
    """Arrow path from the right side of `src` to the left side of `dst` (an elbow when the rows differ)."""
    a, b = NODES[src], NODES[dst]
    start, end = (a.x + a.w, a.center_y), (b.x, b.center_y)
    if a.center_y == b.center_y:
        return [start, end]
    mid = elbow_x if elbow_x is not None else (start[0] + end[0]) // 2
    return [start, (mid, start[1]), (mid, end[1]), end]


EDGES: dict[str, tuple[str, str, list[tuple[float, float]]]] = {
    "gen_kraw": ("gen", "kraw", _edge("gen", "kraw")),
    "kraw_flink": ("kraw", "flink", _edge("kraw", "flink")),
    "flink_kdp": ("flink", "kdp", _edge("flink", "kdp")),
    "kdp_lightning": ("kdp", "lightning", _edge("kdp", "lightning", 802)),
    "lightning_serve": ("lightning", "serve", _edge("lightning", "serve")),
    "kdp_tableflow": ("kdp", "tableflow", _edge("kdp", "tableflow", 802)),
    "tableflow_iceberg": ("tableflow", "iceberg", _edge("tableflow", "iceberg")),
}


@dataclass(frozen=True)
class Step:
    title: str
    lines: tuple[str, ...]
    nodes: tuple[str, ...]
    edge: str | None
    fmt: str
    metric: str
    color: Color


STEPS: tuple[Step, ...] = (
    Step("1  Ingest: events enter Kafka",
         ("datagen.py replays a seeded simulation of orders, stock levels and shipment events.",
          "Each message is validated against the topic contract (topics.py) and produced as JSON, keyed by "
          "order_id, inventory_key or shipment_id."),
         ("gen", "kraw"), "gen_kraw", "JSON", "3 raw topics", C_KAFKA),
    Step("2  Durable log: Kafka raw topics",
         ("One KRaft broker with topic auto-creation disabled: every topic is created from the contract.",
          "Upsert topics are compacted (newest value per key); append topics keep 7 days of history."),
         ("kraw",), None, "JSON", "7 topics in total", C_KAFKA),
    Step("3  Process: Flink SQL on event time",
         ("Four jobs submitted through the SQL Gateway: temporal join of shipments to stock, aggregation, "
          "first-row deduplication and a 1 hour tumbling window.",
          "5 s watermark delay; exactly-once checkpoints every 15 s into the flink-state bucket on S3."),
         ("kraw", "flink"), "kraw_flink", "Flink SQL", "checkpoint 15 s", C_FLINK),
    Step("4  Data products are written back to Kafka",
         ("order_state, sku_stock_health, sla_breach_alerts and fulfilment_kpis become topics in their own "
          "right, so every downstream consumer reads the same business logic.",),
         ("flink", "kdp"), "flink_kdp", "JSON", "4 data products", C_FLINK),
    Step("5  Lightning Tables: what is true right now",
         ("A consumer upserts the newest version per key into SQLite or PostgreSQL; offsets are committed "
          "after the batch is stored, so a replay never moves a row backwards.",
          "Local emulation of the Confluent service."),
         ("kdp", "lightning"), "kdp_lightning", "SQL upsert", "latest row per key", C_LIGHTNING),
    Step("6  Serve: low-latency point lookups",
         ("POST /query accepts one read-only SELECT with a row cap and a timeout; aggregates, DDL and "
          "writes are rejected.",
          "Streamlit shows at-risk orders, SKU stock health and the alerts feed."),
         ("lightning", "serve"), "lightning_serve", "SELECT", "read-only API", C_SERVE),
    Step("7  Tableflow: topics become tables",
         ("One Flink job per topic (orders, shipment_events, sla_breach_alerts, fulfilment_kpis) writes "
          "to Iceberg in append mode, because PyIceberg cannot read equality deletes.",
          "Local emulation of the Confluent service."),
         ("kdp", "tableflow"), "kdp_tableflow", "Iceberg v2", "4 tables", C_TABLEFLOW),
    Step("8  Iceberg: history you can query",
         ("Every successful checkpoint commits a snapshot: ACID writes, time travel and schema evolution on "
          "Parquet files in SeaweedFS S3, behind an Iceberg REST catalog.",
          "analytics.py reads them with PyIceberg and DuckDB for the historical report."),
         ("tableflow", "iceberg"), "tableflow_iceberg", "Parquet", "snapshot per 15 s", C_ICEBERG),
)


# ------------------------------------------------------------------------------------------------ drawing


def _rounded(draw: ImageDraw.ImageDraw, box: tuple[float, float, float, float], radius: int, fill: Color,
             outline: Color | None = None, width: int = 1) -> None:
    draw.rounded_rectangle(box, radius=radius, fill=fill, outline=outline, width=width)


def _centered(draw: ImageDraw.ImageDraw, cx: float, y: float, text: str, font, fill: Color) -> None:
    draw.text((cx - text_width(text, font) / 2, y), text, font=font, fill=fill)


def draw_arrow(draw: ImageDraw.ImageDraw, points: Sequence[tuple[float, float]], color: Color,
               width: int = 3) -> None:
    """Polyline with an arrow head on its last segment."""
    draw.line(list(points), fill=color, width=width, joint="curve")
    (x0, y0), (x1, y1) = points[-2], points[-1]
    angle = math.atan2(y1 - y0, x1 - x0)
    size = 11
    left = (x1 - size * math.cos(angle - 0.45), y1 - size * math.sin(angle - 0.45))
    right = (x1 - size * math.cos(angle + 0.45), y1 - size * math.sin(angle + 0.45))
    draw.polygon([(x1, y1), left, right], fill=color)


def draw_node(draw: ImageDraw.ImageDraw, node: Node, state: str, pulse: float) -> None:
    """state: 'idle' (not reached yet), 'done' (already shown) or 'active' (pulsing, full colour)."""
    x, y, w, h = node.x, node.y, node.w, node.h
    if state == "active":
        for grow, strength in ((10, 0.10), (6, 0.18), (3, 0.30)):
            g = grow + 3 * pulse
            _rounded(draw, (x - g, y - g, x + w + g, y + h + g), 16 + int(g), blend(BG, node.color, strength))
        fill, border, title_c, text_c = blend(PANEL, node.color, 0.16 + 0.10 * pulse), node.color, TEXT, TEXT
        border_w = 3
    elif state == "done":
        fill, border = PANEL, blend(BORDER, node.color, 0.55)
        title_c, text_c, border_w = blend(MUTED, node.color, 0.6), MUTED, 2
    else:
        fill, border, title_c, text_c, border_w = PANEL, BORDER, DIM, DIM, 2
    _rounded(draw, (x, y, x + w, y + h), 14, fill, border, border_w)
    _centered(draw, x + w / 2, y + 16, node.title, fit_font(node.title, 17, w - 16, bold=True), title_c)
    for i, line in enumerate(node.lines):
        _centered(draw, x + w / 2, y + 47 + i * 21, line, fit_font(line, 13, w - 14), text_c)
    badge = node.tag
    bfont = load_font(12, bold=True)
    bw = text_width(badge, bfont) + 18
    bx0, by0 = x + w / 2 - bw / 2, y + h - 30
    badge_fill = blend(PANEL, node.color, 0.85 if state == "active" else 0.25)
    _rounded(draw, (bx0, by0, bx0 + bw, by0 + 20), 10, badge_fill)
    _centered(draw, x + w / 2, by0 + 3, badge, bfont, BG if state == "active" else text_c)


def draw_header(draw: ImageDraw.ImageDraw) -> None:
    draw.text((30, 24), "Streamhouse retail demo: technical application flow", font=load_font(30, True), fill=TEXT)
    draw.text((30, 66), "Kafka  >  Flink  >  Lightning Tables  +  Tableflow  >  Iceberg", font=load_font(17),
              fill=MUTED)
    for i, (label, color) in enumerate((("Kafka", C_KAFKA), ("Flink", C_FLINK), ("Lightning", C_LIGHTNING),
                                        ("Tableflow", C_TABLEFLOW), ("Iceberg", C_ICEBERG))):
        x = 690 + i * 100
        draw.ellipse((x, 72, x + 12, 84), fill=color)
        draw.text((x + 18, 68), label, font=load_font(13), fill=MUTED)


def draw_panel(draw: ImageDraw.ImageDraw, step: Step, index: int, fraction: float) -> None:
    """Bottom panel: step title, explanation, format and metric chips, progress dots."""
    top = 520
    _rounded(draw, (20, top, WIDTH - 20, HEIGHT - 20), 16, PANEL, blend(BORDER, step.color, 0.5), 2)
    draw.rectangle((20 + 14, top + 22, 20 + 18, top + 62), fill=step.color)
    draw.text((52, top + 20), step.title, font=load_font(26, True), fill=step.color)
    body, y = load_font(18), top + 74
    for paragraph in step.lines:
        for line in wrap_text(paragraph, body, WIDTH - 120):
            draw.text((52, y), line, font=body, fill=TEXT)
            y += 27
        y += 8
    chip_font = load_font(15, True)
    cx = 52
    for label, value in (("format", step.fmt), ("config", step.metric)):
        text = f"{label}: {value}"
        cw = text_width(text, chip_font) + 28
        _rounded(draw, (cx, HEIGHT - 80, cx + cw, HEIGHT - 48), 16, blend(PANEL, step.color, 0.2), step.color, 2)
        draw.text((cx + 14, HEIGHT - 73), text, font=chip_font, fill=TEXT)
        cx += cw + 14
    # progress dots: one per step, the current one grows with the frame
    n = len(STEPS)
    for i in range(n):
        x = WIDTH - 60 - (n - 1 - i) * 30
        if i == index:
            r = 7 + 2 * fraction
            draw.ellipse((x - r, HEIGHT - 64 - r, x + r, HEIGHT - 64 + r), fill=step.color)
        else:
            draw.ellipse((x - 5, HEIGHT - 69, x + 5, HEIGHT - 59), fill=blend(BORDER, STEPS[i].color, 0.6)
                         if i < index else BORDER)


def render_frame(step_index: int, frame_index: int) -> Image.Image:
    """One frame: step `step_index` (0-based), frame `frame_index` of FRAMES_PER_STEP."""
    step = STEPS[step_index]
    fraction = (frame_index + 1) / FRAMES_PER_STEP  # 0.25 .. 1.0
    pulse = 0.5 - 0.5 * math.cos(2 * math.pi * frame_index / FRAMES_PER_STEP)
    img = Image.new("RGB", (WIDTH, HEIGHT), BG)
    draw = ImageDraw.Draw(img)
    draw_header(draw)

    seen_nodes = {n for earlier in STEPS[:step_index] for n in earlier.nodes}
    seen_edges = {earlier.edge for earlier in STEPS[:step_index] if earlier.edge}
    for key, (_src, _dst, path) in EDGES.items():
        if key == step.edge:
            draw_arrow(draw, path, blend(DIM, step.color, 0.35 + 0.65 * pulse), width=4)
        else:
            draw_arrow(draw, path, blend(BORDER, step.color, 0.0) if key not in seen_edges
                       else blend(BORDER, NODES[EDGES[key][0]].color, 0.5), width=2)
    for key, node in NODES.items():
        state = "active" if key in step.nodes else "done" if key in seen_nodes else "idle"
        draw_node(draw, node, state, pulse)

    if step.edge:
        path = EDGES[step.edge][2]
        px, py = point_on_path(path, fraction)
        for r, strength in ((15, 0.18), (10, 0.35)):
            draw.ellipse((px - r, py - r, px + r, py + r), fill=blend(BG, step.color, strength))
        draw.ellipse((px - 6, py - 6, px + 6, py + 6), fill=step.color)
        # format label above the middle of the active arrow
        mx, my = point_on_path(path, 0.5)
        label = step.fmt
        lfont = load_font(12, True)
        lw = text_width(label, lfont) + 14
        if len(path) == 2:  # straight arrow: label above the node row
            lx, ly = mx, MAIN_Y - 40
        else:  # elbow: label in the free space right of the vertical segment, between the two rows
            lx, ly = path[1][0] + 10 + lw / 2, MAIN_Y + 50
        _rounded(draw, (lx - lw / 2, ly, lx + lw / 2, ly + 20), 10, BG, step.color, 1)
        _centered(draw, lx, ly + 3, label, lfont, step.color)
    draw_panel(draw, step, step_index, fraction)
    return img


def build_frames() -> list[Image.Image]:
    """All frames in play order (len(STEPS) * FRAMES_PER_STEP)."""
    return [render_frame(s, f) for s in range(len(STEPS)) for f in range(FRAMES_PER_STEP)]


def save_gif(frames: Sequence[Image.Image], output: Path, frame_ms: int = FRAME_MS) -> Path:
    """Write the frames as an endlessly looping GIF (one adaptive palette per frame, no dithering)."""
    if not frames:
        raise StreamhouseError("no frames to save")
    output.parent.mkdir(parents=True, exist_ok=True)
    quantized = [f.quantize(colors=256, method=Image.Quantize.MEDIANCUT, dither=Image.Dither.NONE) for f in frames]
    quantized[0].save(output, save_all=True, append_images=quantized[1:], duration=frame_ms, loop=0,
                      disposal=1, optimize=False)
    log.info("wrote %s (%d frames, %d ms each, %d KiB)", output, len(frames), frame_ms, output.stat().st_size // 1024)
    return output


# ------------------------------------------------------------------------------------------------- README

README_HEADING = "## Application Flow Diagram"


def readme_section(readme: Path, gif: Path) -> str:
    """The markdown of the section, with the GIF path written relative to the README (posix separators)."""
    rel = Path(os.path.relpath(gif, readme.parent)).as_posix()
    return (
        f"{README_HEADING}\n\n"
        f"![Animated technical flow: Kafka, Flink, Lightning Tables, Tableflow and Iceberg]({rel})\n\n"
        f"*Figure: the technical flow in eight steps (500 ms per frame). Events enter Kafka, Flink turns them into "
        f"data products, Lightning Tables serve the latest state and Tableflow writes the history to Iceberg. "
        f"Regenerate it with `.venv/bin/python -m streamhouse_retail.flow_gif`; the GIF is also available as "
        f"[`{rel}`]({rel}).*\n\n"
    )


def update_readme(readme: Path, gif: Path) -> bool:
    """Insert the section before '## Quick start' (or append). Returns False when it is already present."""
    if not readme.exists():
        raise StreamhouseError(f"README not found: {readme}")
    text = readme.read_text(encoding="utf-8")
    if README_HEADING in text:
        return False
    section = readme_section(readme, gif)
    marker = "## Quick start"
    if marker in text:
        text = text.replace(marker, section + marker, 1)
    else:
        text = text.rstrip("\n") + "\n\n" + section.rstrip("\n") + "\n"
    readme.write_text(text, encoding="utf-8")
    return True


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Generate the animated application-flow GIF.")
    parser.add_argument("--output", type=Path, default=DEFAULT_GIF, help="GIF path (default: %(default)s)")
    parser.add_argument("--readme", type=Path, default=DEFAULT_README, help="README to update")
    parser.add_argument("--no-readme", action="store_true", help="do not touch the README")
    args = parser.parse_args(argv)
    setup_logging()
    try:
        save_gif(build_frames(), args.output)
        if not args.no_readme:
            added = update_readme(args.readme, args.output)
            log.info("README %s", "updated" if added else "already has the section")
    except (StreamhouseError, OSError) as exc:
        log.error("%s", exc)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
