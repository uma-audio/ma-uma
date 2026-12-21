"""Exercise provider setup with the Music Assistant server's own models."""

from pathlib import Path
from unittest import IsolatedAsyncioTestCase
from unittest.mock import Mock

from music_assistant.mass import MusicAssistant
from music_assistant.models.player_provider import PlayerProvider
from music_assistant_models.config_entries import ProviderConfig
from music_assistant_models.enums import ProviderType
from music_assistant_models.provider import ProviderManifest

import uma


class TestUma(IsolatedAsyncioTestCase):
    async def test_setup(self) -> None:
        folder = Path(uma.__file__).parent
        manifest = await ProviderManifest.parse(str(folder / "manifest.json"))
        self.assertEqual(manifest.domain, folder.name)
        self.assertEqual(manifest.type, ProviderType.PLAYER)

        config = ProviderConfig(
            values={}, type=manifest.type, domain=manifest.domain, instance_id="uma"
        )
        mass = Mock(spec=MusicAssistant, cache=Mock())
        provider = await uma.setup(mass, manifest, config)
        self.assertIsInstance(provider, PlayerProvider)
        self.assertEqual(provider.domain, "uma")
        await provider.discover_players()
