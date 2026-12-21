<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/uma-dark.webp">
  <img src="docs/uma-light.webp" alt="Uma">
</picture>

# Uma for Music Assistant

Play music on Uma speakers, group rooms, adjust volume and mute, and send
announcements from Music Assistant. Each speaker appears as a player and
reports changes made on the speaker itself.

Uma lowers music during local announcements. You can play an announcement
more quietly, but its volume cannot exceed the speaker's current level.

Use Music Assistant 2.11 or nightly and speaker firmware with Conductor audio
v3 and control v1. Keep speakers and server on a trusted network. Speakers
fetch audio from Music Assistant's stream server, so its base URL must be
reachable from each speaker.

## Player options

- To hear stereo across two grouped speakers, set **Speaker channel** to
  **Left** on one and **Right** on the other. The selection stays on each
  speaker after ungrouping. Set both back to **Mono** for full mixes.
- Set input priorities on the speaker with the input. Higher numbers win
  among ready inputs. Bluetooth and USB default to 10, HTTP to 1. HTTP
  includes Music Assistant and other network music. A custom group input
  order overrides these priorities.
- Set **Group latency** (50–1270 ms) on the leader or a standalone speaker.
  A change takes effect on the next segment. Each speaker can prefer
  BeatLock Fixed or Float for clock synchronization.
- Choose FLAC or Opus on the speaker sending audio to the group. You can
  adjust the Opus bitrate and allow fallback from FLAC to Opus. These
  settings affect the audio between speakers. Music Assistant still sends
  stereo FLAC or WAV.

Music Assistant shows the speaker supplying a remote input and can load
Bluetooth cover art when the phone provides it. Device information includes
the available ESP32 and STM32 firmware versions.

## Choose the preferred input for a group

Open the group leader's player options and choose **Preferred group input**.
Each choice names the room and input. For example, choose **Hall · USB** to
give that input priority whenever it has audio ready. Selecting an idle input
leaves playback on a ready source.

The list shows the group's priority order. Each selection moves one input
to the top and keeps the others in order. Choose **Use speaker priorities**
to restore each speaker's own settings. The leader saves the override until
you reset it or dissolve the group.

The option appears once the leader reports every member's inputs. If someone
changes the group while you edit it, check the refreshed list and try again.

## Enable DEV SERVER on Home Assistant OS

1. In the Home Assistant app store, add `https://github.com/music-assistant/home-assistant-addon`
   under **Repositories** and install **Music Assistant DEV SERVER**.
2. Stop the regular Music Assistant app. Both apps use the same ports and
   keep separate data.
3. Leave **Server repository** and **Frontend repository** blank. Use the
   [installer](#test-a-pushed-checkout) below, or set **Provider repository**
   to `uma-audio/ma-uma@main` in **Configuration** and start the app.
4. Open **Web UI** and add **Uma** under player providers. Select a discovered
   speaker and start playback. To switch back, stop DEV SERVER and start the
   regular app.

Discovery uses `_conductor._udp.local.` over mDNS. If multicast cannot reach a
speaker, add its IPv4 address under **Manual IP addresses for discovery** in
the provider's advanced settings. Manual discovery uses UDP 4011 for control
and UDP 4010 for group audio.

## Manage Bluetooth

In the speaker's Uma settings, **Start pairing** disconnects the current phone and
opens pairing for up to three minutes. **Stop pairing** closes the window early.
Use **Refresh devices** to see paired addresses and connection status. **Forget
device** removes that pairing from this speaker after confirmation. The phone
must pair again before it can reconnect.

## Rename a speaker

Open the Uma player's setup flow in Music Assistant and edit **Name on the Uma
speaker**. Use up to 31 UTF-8 bytes. Saving a changed name interrupts playback
and restarts that speaker. It comes back under the same device ID. Bluetooth
and network discovery use the new name. A custom display name set in Music
Assistant stays local and can override what Music Assistant shows.

## Stereo pairs

In Music Assistant's player output settings, combine two idle, ungrouped Uma
speakers into a stereo player. Choose **Front left** and **Front right**, then
name the pair. Both speakers need to be online and support channel selection.
The left speaker receives the stereo stream and leads the right speaker.

**Combining removes the two individual Uma outputs.** Music Assistant deletes
an individual player, including its queue and settings, if that was its last
output. The pair has its own queue. Volume and mute apply to both speakers.
Set up Bluetooth, input priorities and the hardware names on the individual
speakers before pairing.

The pair stays together across restarts. It is unavailable while either
speaker is offline or belongs to another group. Remove the stereo player
to use the speakers separately or regroup them. Uma restores each speaker's
previous channel when reachable. Keep the provider installed until both
speakers are back.

## Announce in several rooms

Target a Music Assistant group of Uma speakers or a stereo pair to announce
over the music. Music Assistant renders one mono clip. The provider prefills
each speaker below its playback threshold, then sends the next block to all
speakers together. Network delay and local scheduling can still introduce
some skew. A single speaker announcement stays in its own room.

When the group cannot stage the clip before playback begins, Music Assistant can
fall back to playing it through the group music stream. That interrupts the
music for the duration of the clip. This fallback also applies to groups with
incompatible outputs and clips longer than about 115 seconds. This leaves
time to prepare the clip within the speaker's two-minute limit.

## Test a pushed checkout

Enable SSH in the **Terminal & SSH** app. Run the [installer](scripts/install-haos.sh)
from this checkout with Bash, Git, curl and SSH installed locally.

```sh
./scripts/install-haos.sh root@homeassistant.local
./scripts/install-haos.sh --branch main --restart -p 2222 root@homeassistant.local
```

By default, the script pins **Provider repository** to the current commit.
Use `--branch NAME` (or `-b NAME`) to fetch the latest commit on that GitHub
branch each time DEV SERVER starts. Use `--restart` to start or restart it now.
SSH aliases work too.

The script warns about local changes and ignores them. If the current commit
is unavailable on GitHub, it warns and stops unless you specify a public
branch. It never pushes or switches your checkout.

See the [official development guide](https://contributors.music-assistant.io/providers/building-a-provider/#on-a-music-assistant-server)
for Docker and [GitHub Issues](https://github.com/uma-audio/ma-uma/issues) for help.

## Development

Run the tests from the repository root without a running server or speakers.
Use the `nightly` image tag to test the development version of Music Assistant.

```sh
docker run --rm --network none --entrypoint python \
  --volume "$PWD:/repo:ro" --workdir /repo \
  ghcr.io/music-assistant/server:2.11 -B -m unittest discover -s tests -v
```

The provider bundles [py-uma](https://github.com/uma-audio/py-uma) under
[`uma/py_uma/`](uma/py_uma/). To refresh it from a sibling checkout, select
the commit below, replace the directory and check that the
[manifest requirements](uma/manifest.json) match its `pyproject.toml`.

```sh
revision=c412e9a19922ff61ddf33ced2219ad8ea83bb494
git rm -r -- uma/py_uma
git -C ../py-uma archive "$revision" src/py_uma | tar -x -C uma --strip-components=1
git -C ../py-uma show "$revision:LICENSE" > uma/py_uma/LICENSE
git add uma/py_uma
```

## Release

1. Wait for the [checks](https://github.com/uma-audio/ma-uma/actions/workflows/validate.yaml)
   on `main` to pass. They include Music Assistant's community catalog checks
   on the 2.11 and nightly channels.
2. On the tested commit, run `git tag -a vX.Y.Z` with the next version.
   Write the release notes in the tag message, then run `git push origin vX.Y.Z`.
3. CI repeats the checks and publishes a GitHub release. The catalog reads
   [`uma/`](uma/) directly from the tagged commit's source archive.

## Community catalog

Uma has not been submitted to the Marketplace. After testing a release, the
repository owner or a listed code owner can
[submit the provider](https://github.com/music-assistant/community-catalog/issues/new?template=submit-provider.yml)
with repository `uma-audio/ma-uma`, folder `uma`, and no tag prefix.

## License

[Apache License 2.0](LICENSE). The bundled [py-uma library](uma/py_uma/LICENSE)
is copyright 2026 x-tech UG (haftungsbeschränkt) and uses the same license.
