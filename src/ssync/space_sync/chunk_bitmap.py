"""A paged bitmap with one independently colored terminal pixel per DATA chunk."""

from __future__ import annotations

from bisect import bisect_right

from rich.style import Style
from rich.text import Text

from .compat import slotted_dataclass

RECEIVED = "green"
MISSING = "red"
PENDING = "grey23"
LAST_ARRIVAL = "cyan"


@slotted_dataclass(frozen=True)
class ChunkPage:
    start: int
    stop: int
    capacity: int
    number: int
    count: int


def chunk_page(total_chunks: int, width: int, height: int, anchor: int = 0) -> ChunkPage:
    capacity = max(1, width) * max(1, height) * 2
    count = (max(0, total_chunks) + capacity - 1) // capacity
    anchor = max(0, min(anchor, total_chunks - 1))
    start = anchor // capacity * capacity
    return ChunkPage(
        start,
        min(start + capacity, max(0, total_chunks)),
        capacity,
        start // capacity + 1 if count else 0,
        count,
    )


def render_chunk_bitmap(
    *,
    total_chunks: int,
    received_ranges: list[tuple[int, int]],
    width: int,
    height: int,
    anchor: int = 0,
    last_arrival: int | None = None,
) -> Text:
    """Two vertical pixels per character; chunks run left to right, then down.

    Foreground colors the upper chunk and background colors the lower chunk.
    Neither chunk's state affects its neighbor's color. Only the visible page
    is visited, so rendering work doesn't grow with the file's chunk count.
    """
    if total_chunks <= 0:
        return Text("No DATA chunks (empty file).", style="grey62")
    width, height = max(1, width), max(1, height)
    page = chunk_page(total_chunks, width, height, anchor)
    ranges = sorted((start, stop) for start, stop in received_ranges if stop > start)
    frontier = max((stop for _, stop in ranges), default=0)
    range_index = bisect_right([stop for _, stop in ranges], page.start)
    colors: list[str | None] = [None] * page.capacity
    for chunk in range(page.start, page.stop):
        while range_index < len(ranges) and ranges[range_index][1] <= chunk:
            range_index += 1
        received = range_index < len(ranges) and ranges[range_index][0] <= chunk
        if received:
            color = LAST_ARRIVAL if chunk == last_arrival else RECEIVED
        else:
            color = MISSING if chunk < frontier else PENDING
        colors[chunk - page.start] = color

    text = Text(style="not bold", no_wrap=True)
    styles: dict[tuple[str | None, str | None], Style] = {}
    for row in range(height):
        for column in range(width):
            upper = colors[row * 2 * width + column]
            lower = colors[(row * 2 + 1) * width + column]
            if upper is None and lower is None:
                text.append(" ")
            else:
                pair = (upper, lower)
                if pair not in styles:
                    styles[pair] = Style(color=upper, bgcolor=lower)
                text.append("▀", style=styles[pair])
        if row + 1 < height:
            text.append("\n")
    return text
