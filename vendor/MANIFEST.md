# Vendored components

The upstream legal notices remain in place. This snapshot uses the following components.

| Component | Upstream revision | License |
| --- | --- | --- |
| VoiceStudio | [aee7183fbbaa0ca3c62d18297a348db42bc2449b](https://github.com/VoiceStudio-Labs/VoiceStudio/tree/aee7183fbbaa0ca3c62d18297a348db42bc2449b) | AGPL-3.0-only |
| `voicestudio-gallery/` (32 tracked files) | [b20ac8dd76eab1c3a5310cdd53179419d206ead2](https://github.com/VoiceStudio-Labs/voicestudio-gallery/tree/b20ac8dd76eab1c3a5310cdd53179419d206ead2) | MIT for repository tooling and docs. See the manifest for individual content licenses. |
| `omnivoice/` (50 tracked files) | [Bundled VoiceStudio tree](https://github.com/VoiceStudio-Labs/VoiceStudio/tree/aee7183fbbaa0ca3c62d18297a348db42bc2449b/omnivoice), derived from [k2-fsa/OmniVoice](https://github.com/k2-fsa/OmniVoice) | Apache-2.0 upstream |

Gallery manifest SHA-256: `05ad3db5cd25d722e1add225b2995c930ec43bf70c123f7b026f851a445fb71b`.

The bundled Thalia and Lucas recordings came from the [original voices-v1 release](https://github.com/debpalash/omnivoice-gallery/releases/tag/voices-v1). Their original checksums and CC-BY-4.0 attribution are recorded in the gallery manifest.

The SHA-256 of each source tree hashes its Git-tracked paths in byte order.
For each path, the input is the path, a NUL byte, and the binary SHA-256 of the
file. Gallery paths are relative to the gallery checkout.

| Source tree | SHA-256 |
| --- | --- |
| `voicestudio-gallery/` | `9e195d4626d63f4b704bee0c122aa9a4ce537d45c5ec8daf4f400484da3d98c0` |
| `omnivoice/` | `6eaf4e2dc4110252d10c145e37f26caa7039b89afbcfaee94690e857e08dd1d2` |

## Wheels

| Wheel | Origin | License | SHA-256 |
| --- | --- | --- | --- |
| `docopt-0.6.2-py2.py3-none-any.whl` | [Upstream 0.6.2](https://files.pythonhosted.org/packages/a2/55/8f8cab2afd404cf578136ef2cc5dfb50baa1761b68c9da1fb1e4eed343c9/docopt-0.6.2.tar.gz) | MIT | `93c7ad5474f8ff436b3a73b1d4e30e7c5307653afc15c373e3db0187a27a5c39` |
| `antlr4_python3_runtime-4.9.3-py3-none-any.whl` | [Upstream 4.9.3](https://files.pythonhosted.org/packages/3e/38/7859ff46355f76f8d19459005ca000b6e7012f2f1ca597746cbcd1fbfe5e/antlr4-python3-runtime-4.9.3.tar.gz) | BSD-3-Clause | `f3b63308b04ce4dbe4eb03da3a51cb731f22cc47031a31eddec1773ce36dccd5` |
| `dora_search-0.1.12-py3-none-any.whl` | [Upstream 0.1.12](https://files.pythonhosted.org/packages/d5/9d/9a13947db237375486c0690f4741dd2b7e1eee20e0ffcb55dbd1b21cc600/dora_search-0.1.12.tar.gz) | MIT | `303b6abca752dff7c75b4ecb82beced03fe4b77a1e838cd0c299ac66e18a4453` |
| `en_core_web_sm-3.8.0-py3-none-any.whl` | [Upstream 3.8.0](https://github.com/explosion/spacy-models/releases/download/en_core_web_sm-3.8.0/en_core_web_sm-3.8.0-py3-none-any.whl) | MIT | `1932429db727d4bff3deed6b34cfc05df17794f4a52eeb26cf8928f7c1a0fb85` |
| `kittentts-0.8.1-py3-none-any.whl` | [Upstream 0.8.1](https://github.com/KittenML/KittenTTS/releases/download/0.8.1/kittentts-0.8.1-py3-none-any.whl) | Apache-2.0 | `482a436c4f1f3192153710376e459ff3689517ebcda7c2b051e2fd4187b41851` |

The release wheels match the SHA-256 hashes pinned in the VoiceStudio lockfile.
Source archive hashes and release wheel hashes are also recorded in [SOURCES.json](wheels/SOURCES.json).
