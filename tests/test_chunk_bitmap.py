from __future__ import annotations

from rich.color import Color
from rich.console import Console
from rich.text import Text

from ssync.space_sync.chunk_bitmap import (
    LAST_ARRIVAL,
    MISSING,
    PENDING,
    RECEIVED,
    chunk_page,
    render_chunk_bitmap,
)


def _pixels(bitmap: Text, width: int) -> list[Color | None]:
    """Read the actual foreground/background pixels in displayed row order."""
    console = Console(color_system="truecolor")
    result: list[Color | None] = []
    for row in range(len(bitmap.plain.splitlines())):
        styles = [bitmap.get_style_at_offset(console, row * (width + 1) + x) for x in range(width)]
        result.extend(style.color for style in styles)
        result.extend(style.bgcolor for style in styles)
    return result


def test_bitmap_distinguishes_individual_chunks_and_pending_after_backfill() -> None:
    bitmap = render_chunk_bitmap(
        total_chunks=16,
        received_ranges=[(0, 2), (4, 6), (8, 10)],
        last_arrival=0,
        width=4,
        height=2,
    )
    assert _pixels(bitmap, 4) == [
        Color.parse(name)
        for name in [
            LAST_ARRIVAL,
            RECEIVED,
            MISSING,
            MISSING,
            RECEIVED,
            RECEIVED,
            MISSING,
            MISSING,
            RECEIVED,
            RECEIVED,
            PENDING,
            PENDING,
            PENDING,
            PENDING,
            PENDING,
            PENDING,
        ]
    ]


def test_one_repair_changes_exactly_one_pixel() -> None:
    before = render_chunk_bitmap(
        total_chunks=128,
        received_ranges=[(0, 57), (58, 128)],
        width=8,
        height=8,
    )
    after = render_chunk_bitmap(
        total_chunks=128,
        received_ranges=[(0, 128)],
        width=8,
        height=8,
    )
    differences = [
        (index, a, b)
        for index, (a, b) in enumerate(zip(_pixels(before, 8), _pixels(after, 8), strict=True))
        if a != b
    ]
    assert differences == [(57, Color.parse(MISSING), Color.parse(RECEIVED))]


def test_file_size_does_not_change_pixel_meaning() -> None:
    small = render_chunk_bitmap(
        total_chunks=16,
        received_ranges=[(0, 5), (6, 10)],
        width=4,
        height=2,
    )
    large = render_chunk_bitmap(
        total_chunks=223697,
        received_ranges=[(0, 5), (6, 10)],
        width=4,
        height=2,
    )
    assert _pixels(small, 4) == _pixels(large, 4)


def test_pages_cover_every_chunk_without_overlap_and_clamp_to_eof() -> None:
    total = 223697
    first = chunk_page(total, 96, 18)
    pages = [chunk_page(total, 96, 18, anchor) for anchor in range(0, total, first.capacity)]
    assert first.capacity == 3456
    assert pages[-1].stop == total
    assert sum(page.stop - page.start for page in pages) == total
    assert all(a.stop == b.start for a, b in zip(pages, pages[1:], strict=False))
    assert chunk_page(total, 96, 18, total + 100) == pages[-1]
    assert chunk_page(total, 96, 18, -100) == first
    assert pages[-1].number == pages[-1].count == len(pages)


def test_final_half_character_has_no_fake_pending_chunk() -> None:
    bitmap = render_chunk_bitmap(
        total_chunks=17,
        received_ranges=[(16, 17)],
        anchor=16,
        width=4,
        height=2,
        last_arrival=16,
    )
    assert _pixels(bitmap, 4) == [Color.parse(LAST_ARRIVAL), *([None] * 15)]


def test_rendering_is_limited_to_visible_page() -> None:
    bitmap = render_chunk_bitmap(
        total_chunks=223697,
        received_ranges=[(0, 223697)],
        anchor=200000,
        width=96,
        height=18,
    )
    assert len(bitmap.plain.splitlines()) == 18
    assert all(len(row) == 96 for row in bitmap.plain.splitlines())
    assert set(_pixels(bitmap, 96)) == {Color.parse(RECEIVED)}


def test_empty_file_has_no_pixels() -> None:
    page = chunk_page(0, 96, 18)
    assert page.number == page.count == page.stop == 0
    bitmap = render_chunk_bitmap(total_chunks=0, received_ranges=[], width=96, height=18)
    assert bitmap.plain == "No DATA chunks (empty file)."
