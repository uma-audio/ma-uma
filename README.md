<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/uma-dark.webp">
  <img src="docs/uma-light.webp" alt="Uma">
</picture>

# Uma for Music Assistant

This community player provider is in early development. Music Assistant can
load it, but it does not discover speakers, register players, or play audio yet.
For direct speaker control in Python, see [py-uma](https://github.com/uma-audio/py-uma).

## Enable DEV SERVER on Home Assistant OS

1. In the Home Assistant app store, add `https://github.com/music-assistant/home-assistant-addon`
   under **Repositories** and install **Music Assistant DEV SERVER**.
2. Stop the regular Music Assistant app. Both apps use the same ports and
   keep separate data.
3. Leave **Server repository** and **Frontend repository** blank. Use the
   [installer](#test-a-pushed-checkout) below, or set **Provider repository**
   to `uma-audio/ma-uma@main` in **Configuration** and start the app.
   To test the first release, use `uma-audio/ma-uma@v0.0.1`.
4. Open **Web UI** and add **Uma** under player providers. The first release
   registers no speakers. To switch back, stop DEV SERVER and start the regular app.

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

To test setup locally without a running server, run this from the repository root.

```sh
docker run --rm --network none --entrypoint python \
  --volume "$PWD:/repo:ro" --workdir /repo \
  ghcr.io/music-assistant/server:2.11 -B -m unittest discover -s tests -v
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

Uma has not been submitted to the Marketplace. Once speaker support is
ready, update the setup instructions and [manifest](uma/manifest.json),
then publish and test a release. The repository owner or a listed code owner
can [submit the provider](https://github.com/music-assistant/community-catalog/issues/new?template=submit-provider.yml)
with repository `uma-audio/ma-uma`, folder `uma`, and no tag prefix.

## License

[Apache License 2.0](LICENSE)
