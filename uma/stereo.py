"""One stereo output backed by two channel-selectable Uma speakers."""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import TYPE_CHECKING

from music_assistant_models.config_entries import ConfigEntry, ConfigValueOption
from music_assistant_models.enums import (
    ChannelLayout,
    ConfigEntryType,
    PlaybackState,
    PlayerFeature,
    PlayerType,
    SpeakerChannel,
)
from music_assistant_models.errors import PlayerCommandFailed, PlayerUnavailableError

from .media import UmaMedia
from .player import UmaPlayer, _command, protocol_id
from .py_uma import (
    Availability,
    ChannelSelection,
    NodeSettings,
    NodeSnapshot,
    Role,
    Volume,
)
from .py_uma import PlaybackState as UmaPlaybackState

if TYPE_CHECKING:
    from music_assistant.models.player import Player
    from music_assistant_models.player import PlayerMedia

    from .provider import UmaProvider
    from .py_uma import UmaClient

STEREO = (SpeakerChannel.FRONT_LEFT, SpeakerChannel.FRONT_RIGHT)
CHANNELS = (ChannelSelection.LEFT, ChannelSelection.RIGHT)


def _channel(node: NodeSnapshot | None) -> ChannelSelection | None:
    if node and node.availability is Availability.ONLINE and node.settings:
        return node.settings.channel_selection
    return None


def candidate(player: UmaPlayer) -> NodeSnapshot | None:
    """Only take idle speakers whose group and channel we can safely change."""
    node = player.client.get_node(player.node_id)
    if (
        player.player is not None
        and player.type is PlayerType.PLAYER
        and player.playback_state is PlaybackState.IDLE
        and player.media.operation is None
        and node is not None
        and node.role is Role.STANDALONE
        and not node.playing
        and (not node.now_playing or node.now_playing.state is UmaPlaybackState.STOPPED)
        and _channel(node) is not None
    ):
        return node
    return None


@dataclass
class StereoPair:
    """Keep the original channels until each individual speaker is released."""

    identifier: str
    name: str
    left: int
    right: int
    original: list[str | None]

    def __post_init__(self) -> None:
        if (
            not isinstance(self.identifier, str)
            or not self.identifier.startswith("uma_stereo_")
            or not isinstance(self.name, str)
            or self.left == self.right
            or not all(isinstance(n, int) and 0 < n < 2**64 for n in self.members)
            or not isinstance(self.original, list)
            or len(self.original) != 2
            or any(c is not None and c not in ChannelSelection for c in self.original)
        ):
            raise ValueError("Invalid Uma stereo pair")

    @property
    def reserved(self) -> set[int]:
        return {
            member
            for member, old in zip(self.members, self.original, strict=True)
            if old is not None
        }

    @property
    def members(self) -> tuple[int, int]:
        return self.left, self.right

    def can_connect(self, client: UmaClient) -> bool:
        """Never take a speaker from another group, even after a restart."""
        left = client.get_node(self.left)
        right = client.get_node(self.right)
        return bool(
            left
            and right
            and _channel(left)
            and _channel(right)
            and (
                left.role is Role.STANDALONE
                or (
                    left.role is Role.LEADER
                    and left.members is not None
                    and all(m.node_id == self.right for m in left.members)
                )
            )
            and (
                right.role is Role.STANDALONE
                or (right.role is Role.FOLLOWER and right.leader_id == self.left)
            )
        )

    def ready(self, client: UmaClient) -> bool:
        left = client.get_node(self.left)
        right = client.get_node(self.right)
        return bool(
            left
            and right
            and _channel(left) is ChannelSelection.LEFT
            and _channel(right) is ChannelSelection.RIGHT
            and left.role is Role.LEADER
            and left.members
            and len(left.members) == 1
            and left.members[0].node_id == self.right
            and right.role is Role.FOLLOWER
            and right.leader_id == self.left
            and right.subscribed_to_leader
        )

    async def connect(self, client: UmaClient) -> None:
        """Use the left speaker as leader for the single, full stereo stream."""
        for member, channel in zip(self.members, CHANNELS, strict=True):
            if not self.can_connect(client):
                raise PlayerUnavailableError(
                    "Uma stereo speakers changed groups or went offline"
                )
            if _channel(client.get_node(member)) != channel:
                await _command(
                    client.set_settings(member, NodeSettings(channel_selection=channel))
                )
        if not self.can_connect(client):
            raise PlayerUnavailableError(
                "Uma stereo speakers changed groups or went offline"
            )
        await _command(client.join(self.right, self.left))
        if not self.ready(client):
            raise PlayerUnavailableError("Could not confirm Uma stereo pair")

    async def release(self, client: UmaClient) -> bool:
        """Restore each reachable speaker, retaining work for disconnected ones."""
        failures = []
        for index, member in enumerate(self.members):
            try:
                await self._restore(client, index, member)
            except (PlayerCommandFailed, PlayerUnavailableError) as err:
                failures.append(err)
        if failures:
            raise ExceptionGroup("Could not restore Uma stereo speakers", failures)
        return not self.reserved

    async def _restore(self, client: UmaClient, index: int, member: int) -> None:
        original = self.original[index]
        node = client.get_node(member)
        if original is None or node is None or _channel(node) is None:
            return
        if (
            member == self.right
            and node.role is Role.FOLLOWER
            and node.leader_id == self.left
        ):
            try:
                await _command(client.leave(member))
            except PlayerCommandFailed, PlayerUnavailableError:
                # py-uma waits for both sides. A disconnected leader cannot
                # confirm the leave even when the follower has detached.
                node = client.get_node(member)
                if not node or node.role is not Role.STANDALONE:
                    raise
        # Respect a new setting made by another controller.
        current = _channel(client.get_node(member))
        if current is None:
            return
        if current == CHANNELS[index] and original != current:
            await _command(
                client.set_settings(
                    member, NodeSettings(channel_selection=ChannelSelection(original))
                )
            )
        self.original[index] = None

    def snapshot(self, client: UmaClient) -> NodeSnapshot:
        """Give MA a single player, with neither speaker's physical identity."""
        left = client.get_node(self.left) or NodeSnapshot(self.left)
        right = client.get_node(self.right)
        volume = None
        if left.volume and right and right.volume:
            volume = Volume(
                max(left.volume.level, right.volume.level),
                left.volume.muted and right.volume.muted,
            )
        return replace(
            left,
            name=self.name,
            endpoint=None,
            role=Role.STANDALONE,
            availability=Availability.ONLINE
            if self.ready(client)
            else Availability.OFFLINE,
            volume=volume,
            members=(),
            leader_id=None,
            subscribed_to_leader=None,
        )


class StereoPlayer(UmaPlayer):
    """Own the two outputs as a fixed layout, never as separate MA group members."""

    _attr_type = PlayerType.MULTI_CHANNEL
    _attr_channel_layout = ChannelLayout.STEREO

    def __init__(self, provider: UmaProvider, pair: StereoPair) -> None:
        self.pair = pair
        super().__init__(
            provider, pair.snapshot(provider.client), pair_id=pair.identifier
        )
        self._attr_device_info.model = "Uma stereo pair"
        self._attr_supported_features.discard(PlayerFeature.SET_MEMBERS)
        self._attr_can_group_with = set()
        # Music goes to the leader. Each speaker mixes announcements locally.
        self.right_media = UmaMedia(
            self.mass, self.client, pair.right, self.protocol_id
        )

    def _overlay_outputs(self, gain: int) -> dict[UmaMedia, int]:
        if not self.pair.ready(self.client):
            raise PlayerUnavailableError("Uma stereo pair is unavailable")
        # Use the same attenuation on each side to preserve the pair's balance.
        return {self.media: gain, self.right_media: gain}

    async def on_detach(self) -> None:
        try:
            await super().on_detach()
        finally:
            await self.right_media.close()

    @property
    def grouping_locked(self) -> bool:
        return True

    async def on_attach(self, player: Player) -> None:
        self._apply_node(self.pair.snapshot(self.client))

    async def get_config_entries(self) -> list[ConfigEntry]:
        entries = await super().get_config_entries()
        for number, (member, channel) in enumerate(
            zip(self.pair.members, CHANNELS, strict=True), 1
        ):
            node = self.client.get_node(member)
            name = node.name if node and node.name else protocol_id(member)
            # MA groups settings for a multi-channel speaker by these keys.
            online = bool(node and node.availability is Availability.ONLINE)
            entries.extend(
                (
                    ConfigEntry(
                        key=f"speaker_{number}_state",
                        type=ConfigEntryType.LABEL,
                        label=f"{name} is online" if online else f"{name} is offline",
                        default_value="online" if online else "offline",
                    ),
                    ConfigEntry(
                        key=f"speaker_{number}_display_name",
                        type=ConfigEntryType.LABEL,
                        default_value=name,
                    ),
                    ConfigEntry(
                        key=f"speaker_{number}_channel_setting",
                        type=ConfigEntryType.STRING,
                        label="Speaker channel",
                        default_value=STEREO[number - 1].value,
                        read_only=True,
                        options=[
                            ConfigValueOption(STEREO[number - 1].value, channel.title())
                        ],
                    ),
                )
            )
        return entries

    async def set_members(
        self,
        player_ids_to_add: list[str] | None = None,
        player_ids_to_remove: list[str] | None = None,
    ) -> None:
        raise PlayerCommandFailed(
            "Remove the Uma stereo pair before regrouping speakers"
        )

    async def ungroup(self) -> None:
        raise PlayerCommandFailed("Remove the Uma stereo pair to separate the speakers")

    async def play_media(self, media: PlayerMedia) -> None:
        if not self.pair.ready(self.client):
            raise PlayerUnavailableError("Uma stereo pair is unavailable")
        await super().play_media(media)

    async def _level(
        self, *, level: float | None = None, muted: bool | None = None
    ) -> None:
        try:
            for member in self.pair.members:
                if not self.pair.ready(self.client):
                    raise PlayerUnavailableError("Uma stereo pair is unavailable")
                await _command(self.client.set_volume(member, level=level, muted=muted))
        finally:
            self.update_node(self.pair.snapshot(self.client))

    async def volume_set(self, volume_level: int) -> None:
        await self._level(level=volume_level / 100)

    async def volume_mute(self, muted: bool) -> None:
        await self._level(muted=muted)
