"""Uma player provider for Music Assistant."""

from __future__ import annotations

from typing import TYPE_CHECKING

from music_assistant.models.player_provider import PlayerProvider

if TYPE_CHECKING:
    from music_assistant.mass import MusicAssistant
    from music_assistant_models.config_entries import ProviderConfig
    from music_assistant_models.provider import ProviderManifest


async def setup(
    mass: MusicAssistant, manifest: ProviderManifest, config: ProviderConfig
) -> PlayerProvider:
    """Load the provider without registering any speakers."""
    return PlayerProvider(mass, manifest, config)
