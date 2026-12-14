"""Tests for flow_gif.py (the animated application-flow GIF)."""

from pathlib import Path

import pytest
from PIL import Image

from streamhouse_retail import flow_gif as fg
from streamhouse_retail.errors import StreamhouseError


def test_blend_endpoints_and_clamp():
    assert fg.blend((0, 0, 0), (100, 200, 50), 0) == (0, 0, 0)
    assert fg.blend((0, 0, 0), (100, 200, 50), 1) == (100, 200, 50)
    assert fg.blend((0, 0, 0), (100, 200, 50), 5) == (100, 200, 50)
    assert fg.blend((0, 0, 0), (100, 200, 50), 0.5) == (50, 100, 25)


def test_point_on_path_straight_and_elbow():
    assert fg.point_on_path([(0, 0), (10, 0)], 0.5) == (5, 0)
    assert fg.point_on_path([(0, 0), (10, 0)], 2) == (10, 0)
    # elbow of total length 20: halfway is the corner
    assert fg.point_on_path([(0, 0), (10, 0), (10, 10)], 0.5) == (10, 0)
    assert fg.point_on_path([(0, 0), (10, 0), (10, 10)], 0.75) == (10, 5)


def test_point_on_path_rejects_short_path():
    with pytest.raises(StreamhouseError):
        fg.point_on_path([(0, 0)], 0.5)


def test_wrap_text_respects_width():
    font = fg.load_font(18)
    lines = fg.wrap_text("one two three four five six seven eight nine ten", font, 120)
    assert len(lines) > 1
    assert " ".join(lines) == "one two three four five six seven eight nine ten"
    assert fg.wrap_text("", font, 100) == []


def test_fit_font_shrinks_to_fit():
    text = "a fairly long label for a narrow box"
    font = fg.fit_font(text, 20, 150)
    assert fg.text_width(text, font) <= 150 or font.size == 9


def test_topology_is_consistent():
    for key, (src, dst, path) in fg.EDGES.items():
        assert src in fg.NODES and dst in fg.NODES, key
        assert path[0][0] == fg.NODES[src].x + fg.NODES[src].w
        assert path[-1][0] == fg.NODES[dst].x
    for step in fg.STEPS:
        assert set(step.nodes) <= set(fg.NODES)
        assert step.edge is None or step.edge in fg.EDGES
    # every edge is explained by at least one step
    assert {s.edge for s in fg.STEPS if s.edge} == set(fg.EDGES)


def test_nodes_stay_inside_canvas():
    for node in fg.NODES.values():
        assert 0 <= node.x and node.x + node.w <= fg.WIDTH
        assert node.y + node.h < 520  # above the explanation panel


def test_render_frame_size_and_pulse_differs():
    a, b = fg.render_frame(2, 0), fg.render_frame(2, 2)
    assert a.size == (fg.WIDTH, fg.HEIGHT)
    assert a.tobytes() != b.tobytes()


def test_build_frames_count():
    frames = fg.build_frames()
    assert len(frames) == len(fg.STEPS) * fg.FRAMES_PER_STEP


def test_save_gif_writes_looping_500ms_gif(tmp_path):
    frames = [fg.render_frame(0, 0), fg.render_frame(0, 1)]
    out = fg.save_gif(frames, tmp_path / "sub" / "flow.gif")
    with Image.open(out) as gif:
        assert gif.format == "GIF"
        assert gif.size == (fg.WIDTH, fg.HEIGHT)
        assert gif.n_frames == 2
        assert gif.info["duration"] == 500
        assert gif.info["loop"] == 0


def test_save_gif_rejects_no_frames(tmp_path):
    with pytest.raises(StreamhouseError):
        fg.save_gif([], tmp_path / "x.gif")


def test_readme_section_uses_relative_posix_path(tmp_path):
    readme, gif = tmp_path / "README.md", tmp_path / "Docs" / "flow.gif"
    section = fg.readme_section(readme, gif)
    assert section.startswith("## Application Flow Diagram")
    assert "![" in section and "(Docs/flow.gif)" in section


def test_update_readme_inserts_before_quick_start_and_is_idempotent(tmp_path):
    readme, gif = tmp_path / "README.md", tmp_path / "Docs" / "flow.gif"
    readme.write_text("# Title\n\nintro\n\n## Quick start\n\nsteps\n", encoding="utf-8")
    assert fg.update_readme(readme, gif) is True
    text = readme.read_text(encoding="utf-8")
    assert text.index("## Application Flow Diagram") < text.index("## Quick start")
    assert fg.update_readme(readme, gif) is False
    assert readme.read_text(encoding="utf-8") == text


def test_update_readme_appends_without_marker(tmp_path):
    readme = tmp_path / "README.md"
    readme.write_text("# Title\n", encoding="utf-8")
    assert fg.update_readme(readme, tmp_path / "f.gif")
    assert readme.read_text(encoding="utf-8").rstrip().endswith("(f.gif).*")


def test_update_readme_missing_file(tmp_path):
    with pytest.raises(StreamhouseError):
        fg.update_readme(tmp_path / "nope.md", tmp_path / "f.gif")


def test_main_writes_gif_and_readme(tmp_path, monkeypatch):
    monkeypatch.setattr(fg, "build_frames", lambda: [fg.render_frame(0, 0)])
    readme = tmp_path / "README.md"
    readme.write_text("# T\n\n## Quick start\n", encoding="utf-8")
    out = tmp_path / "Docs" / "flow.gif"
    assert fg.main(["--output", str(out), "--readme", str(readme)]) == 0
    assert out.exists() and "Application Flow Diagram" in readme.read_text(encoding="utf-8")


def test_main_no_readme_and_error_exit_code(tmp_path, monkeypatch):
    monkeypatch.setattr(fg, "build_frames", lambda: [fg.render_frame(0, 0)])
    readme = tmp_path / "README.md"
    readme.write_text("# T\n", encoding="utf-8")
    assert fg.main(["--output", str(tmp_path / "a.gif"), "--readme", str(readme), "--no-readme"]) == 0
    assert "Application Flow" not in readme.read_text(encoding="utf-8")
    assert fg.main(["--output", str(tmp_path / "b.gif"), "--readme", str(tmp_path / "missing.md")]) == 1


def test_default_paths_point_into_the_project():
    assert fg.DEFAULT_GIF == Path(fg.ROOT) / "Docs" / "streamhouse-application-flow.gif"
    assert fg.DEFAULT_README.name == "README.md"
