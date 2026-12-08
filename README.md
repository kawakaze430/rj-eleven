<p align="center"><img src="docs/logo.png" alt="" width="100"></p>

# RJ Eleven

RJ Eleven is a local voice studio for voice cloning, voice design, dubbing,
and dictation. It is based on [VoiceStudio](https://github.com/VoiceStudio-Labs/VoiceStudio).
See [the component inventory](vendor/MANIFEST.md) for source and license details.

[![CI](https://github.com/kawakaze430/rj-eleven/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/kawakaze430/rj-eleven/actions/workflows/ci.yml)
[![License: AGPL-3.0](https://img.shields.io/badge/license-AGPL--3.0-52525b)](LICENSE)

## Run from source

Use Python 3.11, Node.js 22, Bun 1.4.2, uv, and FFmpeg.

```sh
git clone https://github.com/kawakaze430/rj-eleven.git
cd rj-eleven
bun install --frozen-lockfile
uv sync --locked --no-group cuda --group cpu
bun run dev:api
```

In a second terminal run `bun run dev:frontend` and open
`http://localhost:3901`. For Electron, use `bun run dev:desktop`.
For NVIDIA CUDA on supported systems, install with
`uv sync --locked --group cuda` and use the same startup commands.
Choose and download the engine models you want from the app.

## Run with Docker Compose

Set `OMNIVOICE_API_KEY` to a locally generated random key, then run
`docker compose -f deploy/docker-compose.yml --profile cpu up --build`.
For NVIDIA or AMD GPUs, use the `gpu` or `rocm` profile respectively.
The container serves the web UI and API on port 3900.

## Optional connections

- Set `RJ_ELEVEN_AUTO_UPDATES=1` when launching Electron to enable scheduled
  update checks against this repository. Manual checks are available in Settings.
- Set `RJ_ELEVEN_REMOTE_GALLERY=1` and `OMNIVOICE_GALLERY_SOURCES=owner/repo` to
  use an external catalogue. The app uses the bundled catalogue by default.
  Recorded community voice clips are fetched only when requested.
- Set `SUPERMETRY_SITE_ID` to your own site ID to configure a destination.
  Delivery still requires the user's consent.
- Set `VITE_RJ_ELEVEN_GITHUB_STARS=1` at renderer build time to enable GitHub
  star counts. The repository link is always available.

See [the engine guides](docs/engines/README.md) and [the API documentation](docs)
for development and usage details.

## Team

### Core team

<table>
<tr>
<td align="center" width="200"><a href="https://github.com/debpalash"><img src="https://github.com/debpalash.png?size=160" width="80" height="80" alt="Palash Debnath"></a><br><b>Palash Debnath</b><br><sub>Creator and Core Team</sub><br><sub><a href="https://palash.dev">palash.dev</a> · <a href="https://github.com/debpalash">GitHub</a> · <a href="https://x.com/idebpalash">X</a></sub></td>
<td align="center" width="200"><a href="https://github.com/velixio"><img src="https://github.com/velixio.png?size=160" width="80" height="80" alt="Shimul Debnath"></a><br><b>Shimul Debnath</b><br><sub>Core Team</sub><br><sub><a href="https://shimul.me">shimul.me</a> · <a href="https://github.com/velixio">GitHub</a> · <a href="https://x.com/shimuldn">X</a></sub></td>
</tr>
</table>

### Contributors

<a href="https://github.com/kevin9327"><img src="https://github.com/kevin9327.png?size=96" width="44" height="44" alt="@kevin9327" title="@kevin9327"></a> <a href="https://github.com/jaketame"><img src="https://github.com/jaketame.png?size=96" width="44" height="44" alt="@jaketame" title="@jaketame"></a> <a href="https://github.com/psiberfunk"><img src="https://github.com/psiberfunk.png?size=96" width="44" height="44" alt="@psiberfunk" title="@psiberfunk"></a> <a href="https://github.com/rudycelekli"><img src="https://github.com/rudycelekli.png?size=96" width="44" height="44" alt="@rudycelekli" title="@rudycelekli"></a> <a href="https://github.com/paoloantinori"><img src="https://github.com/paoloantinori.png?size=96" width="44" height="44" alt="@paoloantinori" title="@paoloantinori"></a> <a href="https://github.com/Chang-Jin-Lee"><img src="https://github.com/Chang-Jin-Lee.png?size=96" width="44" height="44" alt="@Chang-Jin-Lee" title="@Chang-Jin-Lee"></a> <a href="https://github.com/swadhinbiswas"><img src="https://github.com/swadhinbiswas.png?size=96" width="44" height="44" alt="@swadhinbiswas" title="@swadhinbiswas"></a> <a href="https://github.com/BichengWang"><img src="https://github.com/BichengWang.png?size=96" width="44" height="44" alt="@BichengWang" title="@BichengWang"></a> <a href="https://github.com/nirmalchatur"><img src="https://github.com/nirmalchatur.png?size=96" width="44" height="44" alt="@nirmalchatur" title="@nirmalchatur"></a> <a href="https://github.com/Shivendra-Coherent"><img src="https://github.com/Shivendra-Coherent.png?size=96" width="44" height="44" alt="@Shivendra-Coherent" title="@Shivendra-Coherent"></a> <a href="https://github.com/marreiradigital"><img src="https://github.com/marreiradigital.png?size=96" width="44" height="44" alt="@marreiradigital" title="@marreiradigital"></a> <a href="https://github.com/nvtoan0201-swe"><img src="https://github.com/nvtoan0201-swe.png?size=96" width="44" height="44" alt="@nvtoan0201-swe" title="@nvtoan0201-swe"></a>

Thank you to everyone who sends code, reports, translations and ideas. [All contributors](https://github.com/VoiceStudio-Labs/VoiceStudio/graphs/contributors) · [Contribute](.github/CONTRIBUTING.md)

## License

RJ Eleven is distributed under [AGPL-3.0](LICENSE). See [LICENSE-NOTICE.md](LICENSE-NOTICE.md)
for upstream notices.
