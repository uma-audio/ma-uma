"""Uma player provider for Music Assistant."""

from __future__ import annotations

from typing import TYPE_CHECKING

from music_assistant_models.enums import ProviderFeature

from .provider import UmaProvider

if TYPE_CHECKING:
    from music_assistant.mass import MusicAssistant
    from music_assistant_models.config_entries import ProviderConfig
    from music_assistant_models.provider import ProviderManifest


async def setup(
    mass: MusicAssistant, manifest: ProviderManifest, config: ProviderConfig
) -> UmaProvider:
    """Create one provider for all Uma speakers on the local network."""
    return UmaProvider(
        mass,
        manifest,
        config,
        {ProviderFeature.SYNC_PLAYERS, ProviderFeature.CREATE_MULTI_CHANNEL_PLAYER},
    )
