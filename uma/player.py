"""Music Assistant's native protocol for an Uma speaker."""

from __future__ import annotations

import asyncio
import time
from contextlib import aclosing
from dataclasses import replace
from typing import TYPE_CHECKING

from music_assistant.constants import (
    CONF_ENTRY_ICY_METADATA_HIDDEN_DISABLED,
    CONF_ENTRY_OUTPUT_CHANNELS,
    PlaybackQuality,
)
from music_assistant.helpers.util import is_valid_mac_address
from music_assistant.models.player_protocol import (
    AnnouncementFeature,
    PlayableFormat,
    PlayerProtocol,
)
from music_assistant.models.setup_flow import SetupFlowError
from music_assistant_models.config_entries import ConfigEntry
from music_assistant_models.enums import (
    ConfigEntryType,
    ContentType,
    ImageType,
    PlaybackState,
    PlayerFeature,
)
from music_assistant_models.errors import (
    ActionUnavailable,
    PlayerCommandFailed,
    PlayerUnavailableError,
)
from music_assistant_models.media_items import MediaItemImage
from music_assistant_models.player import DeviceInfo, PlayerMedia, PlayerSource

from . import py_uma
from .artwork import Cover, inline_cover
from .bluetooth import BluetoothSettings
from .device import device_command
from .group_inputs import GROUP_INPUT, GroupInputs
from .media import UmaMedia
from .options import SOURCE_NAMES, player_options, write_option
from .py_uma import (
    Availability,
    MediaState,
    NodeUnavailable,
    PlayerAction,
    Role,
    SourceAction,
    SourceCapability,
    UmaError,
    UnknownNode,
)

if TYPE_CHECKING:
    from collections.abc import Awaitable

    from music_assistant.models.player import Player
    from music_assistant.models.setup_flow import SetupSession
    from music_assistant_models.config_entries import ConfigActionResult
    from music_assistant_models.player import PlayerOption, PlayerOptionValueType

    from .provider import UmaProvider
    from .py_uma import GroupChange, NodeSnapshot, Source


_PLAY_PAUSE = SourceCapability.PLAY | SourceCapability.PAUSE
_SKIP = SourceCapability.NEXT | SourceCapability.PREVIOUS


def protocol_id(node_id: int) -> str:
    """Identify a physical speaker across address and name changes."""
    return f"uma_{node_id:016x}"


async def _command[T](request: Awaitable[T]) -> T:
    try:
        return await request
    except (NodeUnavailable, UnknownNode) as err:
        raise PlayerUnavailableError(str(err)) from err
    except (UmaError, OSError) as err:
        raise PlayerCommandFailed(str(err)) from err
    except ValueError:
        raise PlayerCommandFailed("Invalid Uma command or stream URL") from None


class UmaPlayer(PlayerProtocol):
    """Control one speaker and report its place in a native Uma group."""

    _attr_poll_interval = 1
    _attr_paused_position_reliable = True
    _attr_trusts_reported_source = True

    def __init__(
        self, provider: UmaProvider, node: NodeSnapshot, *, pair_id: str | None = None
    ) -> None:
        super().__init__(provider, pair_id or protocol_id(node.node_id))
        self._physical = pair_id is None
        self.node_id = node.node_id
        self.client = provider.client
        self._option_lock = asyncio.Lock()
        self._version_task: asyncio.Task[None] | None = None
        self.bluetooth = BluetoothSettings(self.client, self.node_id)
        self.media = UmaMedia(self.mass, self.client, self.node_id, self.protocol_id)
        self._attr_device_info = DeviceInfo(
            manufacturer="Uma Audio", model="Uma speaker"
        )
        # Uma firmware uses the Wi-Fi MAC as its 64-bit node ID.
        if self._physical and 1 < self.node_id < 1 << 48:
            mac = self.node_id.to_bytes(6).hex(":")
            if is_valid_mac_address(mac):
                self._attr_device_info.mac_address = mac
        self._attr_supported_features = {
            PlayerFeature.PLAY_MEDIA,
            PlayerFeature.PAUSE,
            PlayerFeature.PLAY_ANNOUNCEMENT,
            PlayerFeature.VOLUME_SET,
            PlayerFeature.VOLUME_MUTE,
            PlayerFeature.SET_MEMBERS,
            PlayerFeature.NEXT_PREVIOUS,
        }
        if self._physical:
            self._attr_supported_features.add(PlayerFeature.OPTIONS)
        self._attr_can_group_with = {provider.instance_id}
        self.group_inputs = GroupInputs(self.client, self.node_id, self._group_option)
        self._apply_node(node)

    @property
    def playable_formats(self) -> list[PlayableFormat]:
        return [
            PlayableFormat(codec, (48000,), (16,))
            for codec in (ContentType.FLAC, ContentType.WAV)
        ]

    @property
    def declares_supported_sample_rates(self) -> bool:
        return True

    @property
    def default_playback_quality(self) -> PlaybackQuality:
        return PlaybackQuality.LOSSLESS_COMPRESSED

    async def get_config_entries(self) -> list[ConfigEntry]:
        """Keep music strictly stereo, with no metadata interleaved in the audio."""
        return [
            replace(CONF_ENTRY_OUTPUT_CHANNELS, value="stereo", hidden=True),
            CONF_ENTRY_ICY_METADATA_HIDDEN_DISABLED,
            *(self.bluetooth.entries() if self._physical else []),
        ]

    async def handle_config_action(
        self, action: str
    ) -> list[ConfigEntry] | ConfigActionResult | None:
        if (
            self._physical
            and (result := await self.bluetooth.handle(action)) is not None
        ):
            return result
        return await super().handle_config_action(action)

    @property
    def setup_flow_available(self) -> bool:
        return self._physical and self.available

    async def run_setup_flow(self, session: SetupSession) -> None:
        """Rename the physical speaker only on explicit form submission."""
        if not self._physical:
            raise SetupFlowError("Only individual Uma speakers can be renamed")
        attached = self.player
        original = self.node.name
        field = ConfigEntry(
            key="uma_speaker_name",
            type=ConfigEntryType.STRING,
            label="Name on the Uma speaker",
            default_value=original,
            description="Changing this name stops playback and restarts the speaker. "
            "The name also appears in Bluetooth and network discovery. "
            "Use up to 31 UTF-8 bytes.",
        )
        errors: dict[str, str] = {}
        while True:
            values = await session.form(
                [field], step_id="rename_speaker", last_step=True, errors=errors
            )
            # The speaker can have moved to a stereo pair while the form
            # was open. Never restart it on behalf of a former player.
            if self.player is None or self.player is not attached:
                raise SetupFlowError(
                    "The Uma speaker is no longer attached to this player."
                )
            name = values[field.key]
            if not isinstance(name, str) or not name.strip():
                errors = {field.key: "Enter a speaker name."}
                continue
            if name == original or name == self.node.name:
                break
            if self.node.name != original:
                raise SetupFlowError(
                    "The speaker name changed. Reopen the form to try again."
                )
            try:
                await device_command(self.client, self.node_id, "set-name", name=name)
            except ValueError:
                errors = {
                    field.key: "Use up to 31 UTF-8 bytes without control characters."
                }
                continue
            except ActionUnavailable as err:
                raise SetupFlowError(str(err)) from err
            break
        # The next discovery update supplies the applied name. Do not retain
        # a desired name that could be replayed after an external rename.
        await session.finish({})

    async def on_attach(self, player: Player) -> None:
        self._apply_node(self.node)
        try:
            info = await self.client.speaker_info(self.node_id)
        except (UmaError, OSError) as err:
            self.logger.debug("Could not read speaker info for %s: %s", self.name, err)
            return
        self._attr_device_info.model = info.model
        self._attr_device_info.manufacturer = info.manufacturer
        self._refresh_versions()

    def _refresh_versions(self) -> None:
        if self._version_task:
            self._version_task.cancel()
        self._attr_device_info.software_version = None
        self._version_task = asyncio.create_task(self._read_versions())

    async def _read_versions(self) -> None:
        """Read a short sample on connection without holding up discovery."""
        try:
            async with (
                asyncio.timeout(5),
                aclosing(self.client.watch_speaker(self.node_id)) as samples,
            ):
                async for sample in samples:
                    main = sample.values.get("main_firmware_revision")
                    audio = sample.values.get("audio_firmware_revision")
                    versions = [f"ESP32 {main}"] if main else []
                    if audio:
                        versions.append(f"STM32 {audio}")
                    if versions:
                        self._attr_device_info.software_version = ", ".join(versions)
                        self.update_state()
                    if main and audio:
                        break
        except (UmaError, OSError) as err:
            self.logger.debug("Could not read firmware for %s: %s", self.name, err)

    async def on_detach(self) -> None:
        self.provider.overlays.detach(self.media)
        if task := self._version_task:
            self._version_task = None
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        self.bluetooth.clear()
        self.group_inputs.clear()
        try:
            await self.media.close()
        except (UmaError, OSError) as err:
            self.logger.debug("Could not stop %s on detach: %s", self.name, err)
        finally:
            self._set_playback(PlaybackState.IDLE)
            await super().on_detach()

    def update_node(self, node: NodeSnapshot) -> None:
        """Publish speaker updates from discovery or a confirmed command."""
        if node != self.node or self._publisher_inputs(node) != self._inputs:
            if (
                self._physical
                and self.player
                and node.availability is Availability.ONLINE
                and not self.available
            ):
                self._refresh_versions()
            if self.available and node.availability is not Availability.ONLINE:
                # A stereo member can join a different group while a clip
                # is being rendered, without detaching the MA player.
                self.provider.overlays.detach(self.media)
            self._apply_node(node)
            self.update_state()

    @property
    def synced_to(self) -> str | None:
        if (
            self.available
            and self.node.role is Role.FOLLOWER
            and self.node.leader_id
            and self.node.subscribed_to_leader is not False
        ):
            return protocol_id(self.node.leader_id)
        return None

    @property
    def prefer_native_grouping(self) -> bool:
        return True

    async def set_members(
        self,
        player_ids_to_add: list[str] | None = None,
        player_ids_to_remove: list[str] | None = None,
    ) -> None:
        """Change membership one speaker at a time, using confirmed topology."""
        if self.protocol_id in (player_ids_to_remove or ()):
            await self.ungroup()
        else:
            for member_id in player_ids_to_remove or ():
                member = self._member(member_id)
                if member.synced_to == self.protocol_id:
                    await member.ungroup()
        for member_id in player_ids_to_add or ():
            if member_id == self.protocol_id:
                continue
            member = self._member(member_id)
            if member.synced_to == self.protocol_id:
                continue
            if member.media.operation is not None:
                await member.stop()
            change = await _command(self.client.join(member.node_id, self.node_id))
            self._apply_group(change)

    async def ungroup(self) -> None:
        """Leave as a follower or dissolve the group as its leader."""
        self._apply_group(await _command(self.client.leave(self.node_id)))

    async def set_option(
        self, option_key: str, option_value: PlayerOptionValueType
    ) -> None:
        if not self._physical:
            raise PlayerCommandFailed("Only individual Uma speakers have these options")
        # Conductor replaces all codec fields in one command. Serialize edits
        # through confirmed readback to preserve concurrent slider changes.
        async with self._option_lock:
            if option_key == GROUP_INPUT:
                if not isinstance(option_value, str):
                    raise PlayerCommandFailed("Unknown Uma group input")
                await _command(self.group_inputs.prefer(option_value))
                return
            node = await _command(
                write_option(self.client, self.node_id, option_key, option_value)
            )
            self.update_node(node)

    def _group_option(self, option: PlayerOption | None) -> None:
        self._attr_options = [o for o in self._attr_options if o.key != GROUP_INPUT]
        if option:
            self._attr_options.append(option)
        self.invalidate_cache()
        self.update_state()

    async def volume_set(self, volume_level: int) -> None:
        node = await _command(
            self.client.set_volume(self.node_id, level=volume_level / 100)
        )
        self.update_node(node)

    async def volume_mute(self, muted: bool) -> None:
        node = await _command(self.client.set_volume(self.node_id, muted=muted))
        self.update_node(node)

    async def play_media(self, media: PlayerMedia) -> None:
        await self._music_command(self.media.play_media(media))

    @property
    def announcement_features(self) -> set[AnnouncementFeature]:
        return {
            AnnouncementFeature.SUPPORTS_VOLUME,
            AnnouncementFeature.COORDINATES_START,
        }

    def _overlay_outputs(self, gain: int) -> dict[UmaMedia, int]:
        return {self.media: gain}

    async def play_announcement(
        self, announcement: PlayerMedia, volume_level: int | None = None
    ) -> None:
        gain = 100
        current = self.volume_level
        if volume_level is not None and self.player and current:
            target = self.mass.players.scale_volume_to_device(
                self.player.player_id, volume_level
            )
            # Speaker volume has a cubic taper. Overlay gain is linear and only attenuates.
            if target < current:
                gain = max(1, round(100 * (target / current) ** 3)) if target else 0
        group = (announcement.custom_data or {}).get("group_player_id")
        outputs = self._overlay_outputs(gain)
        if group or len(outputs) > 1:
            if self.player is None:
                raise PlayerUnavailableError("Uma player detached")
            await self.provider.overlays.play(
                group, self.player.player_id, announcement, outputs
            )
        else:
            await _command(self.media.play_announcement(announcement, gain))

    async def play(self) -> None:
        if self.media.operation is not None:
            await self._music_command(self.media.play())
        else:
            await _command(self.client.player_command(self.node_id, PlayerAction.PLAY))

    async def pause(self) -> None:
        if self.media.operation is not None:
            await self._music_command(self.media.pause())
        else:
            await _command(self.client.player_command(self.node_id, PlayerAction.PAUSE))

    async def stop(self) -> None:
        if self.media.operation is not None:
            await self._music_command(self.media.stop())
        elif self.playback_state is not PlaybackState.IDLE:
            await _command(self.client.player_command(self.node_id, PlayerAction.STOP))

    async def next_track(self) -> None:
        await self._skip(SourceAction.NEXT)

    async def previous_track(self) -> None:
        await self._skip(SourceAction.PREVIOUS)

    async def _skip(self, action: SourceAction) -> None:
        # USB has no track metadata to confirm a forwarded skip. Get the publisher's ACK.
        node = self.client.get_node(self.node_id)
        if (
            node is None
            or node.publisher_id != self.node.publisher_id
            or node.publisher_instance != self.node.publisher_instance
            or node.publisher_source != self.node.publisher_source
            or self.client.active_source(self.node_id) is None
        ):
            raise PlayerUnavailableError("Uma publisher changed or is unavailable")
        await _command(
            self.client.source_action(node.publisher_id or self.node_id, action)
        )

    @property
    def needs_poll(self) -> bool:
        """Only operation progress is missing from the speaker's push updates."""
        return self.available and self.media.operation is not None

    async def poll(self) -> None:
        if self.needs_poll:
            status = await self._music_command(self.media.poll())
            if status and status.state is MediaState.FAILED:
                self.logger.warning(
                    "Playback failed on %s: %s", self.name, status.error
                )

    def _member(self, member_id: str) -> UmaPlayer:
        player = self.provider.get_protocol(member_id)
        if (
            not isinstance(player, UmaPlayer)
            or player.provider is not self.provider
            or player.grouping_locked
        ):
            raise PlayerCommandFailed(f"Unknown Uma speaker {member_id}")
        return player

    def _apply_group(self, change: GroupChange) -> None:
        # MA may plan its next step before the subscription delivers these updates.
        former = (self.client.get_node(i) for i in change.former_member_ids)
        for node in (change.node, change.leader, *former):
            if node is None:
                continue
            player = self.provider.get_protocol(protocol_id(node.node_id))
            if isinstance(player, UmaPlayer):
                player.update_node(node)

    async def _music_command[T](self, request: Awaitable[T]) -> T:
        previous = self.media.status
        try:
            return await _command(request)
        finally:
            if self.media.status is not previous:
                self._apply_music()
                self.update_state()

    def _apply_music(self) -> None:
        status = self.media.status
        if status is None:
            self._apply_source(self.node, music_ended=True)
            return
        state = (
            PlaybackState.PAUSED
            if status.state is MediaState.PAUSED
            else PlaybackState.PLAYING
        )
        media = self.media.current_media
        self._set_playback(
            state,
            media.source_id if media and media.source_id else self.protocol_id,
            media,
            status.position_frames / 48000,
        )

    def _apply_node(self, node: NodeSnapshot) -> None:
        self.node = node
        self._inputs = self._publisher_inputs(node)
        self._attr_name = node.name or f"Uma {node.node_id:016x}"
        self._attr_available = node.availability is Availability.ONLINE
        self._attr_device_info.ip_address = (
            node.endpoint.host if node.endpoint else None
        )
        self._attr_volume_level = (
            round(node.volume.level * 100) if node.volume else None
        )
        self._attr_volume_muted = node.volume.muted if node.volume else None
        options = player_options(node) if self._physical and self.available else []
        # Input order arrives on a separate topic from regular node state.
        options.extend(o for o in self._attr_options if o.key == GROUP_INPUT)
        if options != self._attr_options:
            self._attr_options = options
            self.invalidate_cache()
        previous_group = self._attr_group_members
        self._attr_group_members = []
        if self.available and node.role is Role.LEADER and node.members:
            self._attr_group_members = [
                self.protocol_id,
                *(protocol_id(m.node_id) for m in node.members),
            ]
        if not self.available:
            self.bluetooth.clear()
            self._set_playback(PlaybackState.IDLE)
        elif self.media.operation is None:
            self._apply_source(node)
        elif self.playback_state is PlaybackState.IDLE:
            self._apply_music()
        if previous_group != self._attr_group_members:
            self.group_inputs.clear()

    def _publisher_inputs(
        self, node: NodeSnapshot
    ) -> tuple[tuple[Source, ...], int | None, Source | None, Cover | None]:
        """A remote publisher's inputs and artwork can change independently."""
        publisher = node
        if node.publisher_id and node.publisher_id != node.node_id:
            publisher = self.client.get_node(node.publisher_id)
            if not publisher or publisher.availability is not Availability.ONLINE:
                return (), None, None, None
        verified = self.client.active_source(self.node_id)
        cover = inline_cover(publisher)
        if (
            cover
            and publisher is not node
            and (
                cover.instance != node.publisher_instance
                or not verified
                or verified.source_id != cover.source
            )
        ):
            cover = None
        return publisher.sources or (), publisher.selected_source_id, verified, cover

    def _apply_source(self, node: NodeSnapshot, *, music_ended: bool = False) -> None:
        """NowPlaying refers to the publisher, whose inputs are local to it."""
        track = node.now_playing or py_uma.NowPlaying(py_uma.PlaybackState.STOPPED)
        publisher_id = node.publisher_id or node.node_id
        sources, selected, verified, cover = self._inputs
        source_id = node.publisher_source or track.source_id or selected
        self._attr_source_list = []
        active = None
        for source in sources:
            caps = source.capabilities
            entry = PlayerSource(
                id=f"uma://{publisher_id:016x}/{source.source_id}",
                name=SOURCE_NAMES.get(source.name, source.name),
                passive=True,
                is_input=source.name in ("usb", "bluetooth"),
                owner_player_id=protocol_id(publisher_id)
                if self._physical and publisher_id != self.node_id
                else None,
                can_play_pause=_PLAY_PAUSE in caps,
                can_next_previous=source == verified and _SKIP in caps,
            )
            self._attr_source_list.append(entry)
            if source.source_id == source_id:
                active = entry
        # An operation can end because another input won. Ignore stale HTTP audio.
        if music_ended and (not active or active.name == "HTTP"):
            self._set_playback(PlaybackState.IDLE)
            return
        if track.state is py_uma.PlaybackState.PAUSED:
            state = PlaybackState.PAUSED
        elif node.playing or track.state is py_uma.PlaybackState.PLAYING:
            state = PlaybackState.PLAYING
        else:
            self._set_playback(PlaybackState.IDLE)
            return
        uri = active.id if active else f"uma://{publisher_id:016x}/{source_id or 0}"
        image_url = track.artwork.url if track.artwork else None
        if not image_url and cover and cover.source == source_id:
            image_url = self.mass.metadata.get_image_url(
                MediaItemImage(
                    type=ImageType.THUMB, path=cover.path, provider=self.provider_id
                )
            )
        media = PlayerMedia(
            uri=uri,
            source_id=uri,
            title=track.title or (active.name if active else None),
            artist=track.artist,
            album=track.album,
            image_url=image_url,
            duration=track.duration_ms / 1000
            if track.duration_ms is not None
            else None,
        )
        position = track.position_ms / 1000 if track.position_ms is not None else None
        self._set_playback(state, uri, media, position)

    def _set_playback(
        self,
        state: PlaybackState,
        source: str | None = None,
        media: PlayerMedia | None = None,
        position: float | None = None,
    ) -> None:
        self._attr_playback_state = state
        self._attr_active_source = source
        self._attr_current_media = media
        self._attr_elapsed_time = position
        self._attr_elapsed_time_last_updated = (
            time.time() if position is not None else None
        )
