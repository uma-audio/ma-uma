"""Identify cover bytes that only the publishing speaker can serve."""

from __future__ import annotations

from dataclasses import dataclass

from .py_uma import Artwork, Availability, NodeSnapshot


@dataclass(frozen=True, slots=True)
class Cover:
    publisher: int
    instance: int | None
    source: int
    artwork: Artwork

    @property
    def path(self) -> str:
        # Cover revisions restart on reboot. Include the publisher's stream instance
        # in MA's image cache key, even when the same speaker keeps publishing.
        return f"cover/{self.publisher:x}/{self.instance}/{self.source}/{self.artwork.revision}"


def inline_cover(node: NodeSnapshot | None) -> Cover | None:
    """Take a binary artwork reference only from the speaker that holds it."""
    if (
        node is None
        or node.availability is not Availability.ONLINE
        or node.publisher_id not in (None, node.node_id)
        or not (track := node.now_playing)
        or not (source := track.source_id)
        or (node.publisher_source or node.selected_source_id or source) != source
        or not (art := track.artwork)
        or art.url
        or not art.size
    ):
        return None
    return Cover(node.node_id, node.publisher_instance, source, art)
