# VoiceStudio Gallery

The community content repository for **[VoiceStudio](https://github.com/VoiceStudio-Labs/VoiceStudio)** —
a marketplace of ready-to-use **designed voices** and **community-contributed
reference voices**, loaded by the app *after install* so the installer stays
small and content can ship without an app release.

[![Validate gallery manifest](https://github.com/VoiceStudio-Labs/voicestudio-gallery/actions/workflows/validate-manifest.yml/badge.svg)](https://github.com/VoiceStudio-Labs/voicestudio-gallery/actions/workflows/validate-manifest.yml)

**Browse it:**

- [voicestudio.sh/voices](https://voicestudio.sh/voices): the voice gallery on
  the VoiceStudio website.
- [voicestudio-labs.github.io/voicestudio-gallery](https://voicestudio-labs.github.io/voicestudio-gallery/):
  the plain listing built from this repo, with the recorded voices playable in
  the browser.

**At a glance:** 50 voices in 3 packs: 24 VoiceStudio Starter presets,
2 recorded Community Voices and 24 World Voices across 12 languages.

## Where this content shows up

| Consumer | Reads | Ref |
| --- | --- | --- |
| VoiceStudio app (Gallery screen) | `manifest.json` over jsDelivr | `@main` |
| [voicestudio.sh/voices](https://voicestudio.sh/voices) | `manifest.json` over jsDelivr | pinned commit |
| Browse page (GitHub Pages) | `manifest.json` from this repo | each push to `main` |

The website pins a specific gallery commit, so new voices appear on it after
the pin in the website's `lib/data/gallery.ts` is bumped. The app picks them
up from `main` within minutes.

## How the app loads this

VoiceStudio fetches `manifest.json` at runtime over the **jsDelivr CDN**
(no rate limits, global cache, works offline once cached):

```
https://cdn.jsdelivr.net/gh/VoiceStudio-Labs/voicestudio-gallery@main/manifest.json
```

Recorded-voice audio is attached to **GitHub Releases** (CDN-backed, e.g.
[`voices-v1`](https://github.com/VoiceStudio-Labs/voicestudio-gallery/releases/tag/voices-v1))
and referenced by URL + SHA-256 from the manifest. Every merge to `main` purges
the jsDelivr cache, so new content reaches the app within minutes. The app caches everything locally and
keeps working offline; its built-in generated archetypes need no network at
all, so the gallery is never empty.

## What's here

```
manifest.json                 # the index — packs + items (presets & voices)
schema/manifest.schema.json   # JSON Schema the app validates against
scripts/validate_manifest.py  # CI gate: same rules the app applies at runtime
scripts/verify_voice_audio.py # CI: downloads each clip, checks hash + WAV + length
scripts/add_voice.py          # maintainers: clip → trimmed, normalised WAV → manifest entry
scripts/curate_submission.py  # the curation bot behind the `approved` label
site/build.py                 # the public browse page (GitHub Pages)
.github/ISSUE_TEMPLATE/       # one-click submission forms
CONTRIBUTING.md               # how to add your voice
```

### Packs

- **VoiceStudio Starter** — 24 designed voices shipped by the VoiceStudio team.
- **Community Voices** — recorded voices from the community, starting with two
  Brazilian Portuguese voices by [@iluucasz](https://github.com/iluucasz).
- **World Voices** — designed voices for 12 languages the app has no built-in
  presets for yet (Dutch, Turkish, Polish, Vietnamese, Indonesian, Swedish,
  Greek, Ukrainian, Czech, Romanian, Danish, Finnish), each previewed in its own
  language.

### Item types

- **`preset`** — a *designed* voice: a validated `instruct` string
  (`"female, middle-aged, low pitch, british accent"`). Tiny, instant, no audio.
- **`voice`** — a *recorded* reference clip (audio) for cloning, hosted as a
  Release asset and referenced by URL + SHA-256.

## Local development

Python 3.11+:

```bash
python -m pip install -r requirements-dev.txt   # jsonschema, pytest, pyyaml
python scripts/validate_manifest.py             # the same checks the app applies
python -m pytest                                # tooling + issue-form tests
python scripts/verify_voice_audio.py            # downloads every recorded clip (network)
python site/build.py                            # builds the browse page into _site/
```

CI runs the first three on every pull request and weekly, so a release asset
that disappears is caught before a user's download fails.

## Contributing

Everyone is welcome — see **[CONTRIBUTING.md](CONTRIBUTING.md)**. The fastest
path is the in-app **"Submit to gallery"** button, which opens a pre-filled
issue here. One rule up front: **no cloning identifiable real people without
their consent.** This is a library of original, designed, and consented voices.

## License

Repository tooling/docs: MIT. Each gallery **item** carries its own `license`
field — respect it. Designed presets shipped by the VoiceStudio team are
OpenRAIL-M (same as the engine).
