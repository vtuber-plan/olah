<h1 align="center">Olah</h1>

<p align="center">
<b>Self-hosted Lightweight Huggingface Mirror Service</b>

Olah is a self-hosted lightweight huggingface mirror service. `Olah` means `hello` in Hilichurlian.
Olah implemented the `mirroring` feature for huggingface resources, rather than just a simple `reverse proxy`.
Olah does not immediately mirror the entire huggingface website but mirrors the resources at the file block level when users download them (or we can say cache them).

Other languages: [中文](README_zh.md)

## Advantages of Olah
Olah has the capability to cache files in chunks while users download them. Upon subsequent downloads, the files can be directly retrieved from the cache, greatly enhancing download speeds and saving bandwidth.
Additionally, Olah offers a range of cache control policies. Administrators can configure which repositories are accessible and which ones can be cached through a configuration file.

## Features
* Huggingface Data Cache
* Models mirror
* Datasets mirror
* Spaces mirror

## Install

### Method 1: With pip

```bash
pip install olah
```

or:

```bash
pip install git+https://github.com/vtuber-plan/olah.git 
```

### Method 2: From source

1. Clone this repository
```bash
git clone https://github.com/vtuber-plan/olah.git
cd olah
```

2. Install the Package
```bash
pip install --upgrade pip
pip install -e .
```

### Method 3: With Docker

Olah publishes a multi-arch (`linux/amd64` and `linux/arm64`) image to Docker Hub for every release:

```bash
docker pull xiahan2019/olah:latest
```

See [Run with Docker](#run-with-docker) for usage.

## Quick Start
Run the command in the console: 
```bash
olah-cli
```

Then set the Environment Variable `HF_ENDPOINT` to the mirror site (Here is http://localhost:8090).

Linux: 
```bash
export HF_ENDPOINT=http://localhost:8090
```

Windows Powershell:
```bash
$env:HF_ENDPOINT = "http://localhost:8090"
```

Starting from now on, all download operations in the HuggingFace library will be proxied through this mirror site.
```bash
pip install -U huggingface_hub
```

```python
from huggingface_hub import snapshot_download

snapshot_download(repo_id='Qwen/Qwen-7B', repo_type='model',
                  local_dir='./model_dir', resume_download=True,
                  max_workers=8)
```

Or you can download models and datasets by using huggingface cli.

Download GPT2:
```bash
hf download openai-community/gpt2 --local-dir gpt2 --no-force-download
```

Download WikiText:
```bash
hf download --repo-type dataset Salesforce/wikitext --local-dir wikitext --no-force-download
```

You can check the path `./repos`, in which olah stores all cached datasets and models.

## Start the server
Run the command in the console: 
```bash
olah-cli
```

Or you can specify the host address and listening port:
```bash
olah-cli --host localhost --port 8090
```
**Note: Please change --mirror-netloc and --mirror-lfs-netloc to the actual URLs of the mirror sites when modifying the host and port.**
```bash
olah-cli --host 192.168.1.100 --port 8090 --mirror-netloc 192.168.1.100:8090
```

The default mirror cache path is `./repos`, you can change it by `--repos-path` parameter:
```bash
olah-cli --host localhost --port 8090 --repos-path ./hf_mirrors
```

**Note that the cached data between different versions cannot be migrated. Please delete the cache folder before upgrading to the latest version of Olah.**

In deployment scenarios, there may be high concurrent downloads, leading to Timeout errors for new connections.
You can increase the number of workers to enhance concurrency in production environments:
```bash
olah-cli --workers 4
```

### Run with Docker

Start the server with the published image (cached repositories are kept in the `olah-repos` volume):
```bash
docker run -d --name olah -p 8090:8090 \
  -v olah-repos:/data/repos \
  xiahan2019/olah:latest --host 0.0.0.0
```

Then point your clients at it by setting `HF_ENDPOINT=http://localhost:8090`, the same as above.

Notes:

- `--host 0.0.0.0` makes the server listen on all interfaces so the published port is reachable. It is required for images up to `0.5.2` and becomes the image default in later releases.
- Each release is also tagged by version (e.g. `xiahan2019/olah:0.5.2`), so you can pin one.
- Other CLI flags work the same way as `olah-cli`, e.g. `--hf-netloc hf-mirror.com` to use an intermediate mirror as the upstream.
- To serve local git mirrors in addition to the proxy cache, also mount `/data/mirrors`.

There is also a ready-made compose file with a `configs.toml` template under [`docker/up`](https://github.com/vtuber-plan/olah/blob/main/docker/up/):
```bash
cd docker/up
docker compose up -d
```
The compose template maps `6881/tcp` and `6881/udp` (BitTorrent), persists BT state
on a `./bt-data` volume, and passes `USE_BT` / `BT_SEED_RATIO` through the
environment (both default off).

The published image does not include BitTorrent (no libtorrent). To use BT from
Docker, build a local image from this repository's sources — the build installs
the `olah[bt]` extra:
```bash
docker build -f docker/build@source/dockerfile -t olah:bt .
```
or install a PyPI release with the extra:
```bash
docker build -f docker/build@pypi/dockerfile \
  --build-arg OLAH_SOURCE='olah[bt]==0.5.2' -t olah:bt .
```
Then run the compose with that image and BT enabled:
```bash
cd docker/up
OLAH_IMAGE=olah:bt USE_BT=true docker compose up -d
```

## More Configurations

Additional configurations can be controlled through a configuration file by passing the `configs.toml` file as a command parameter:
```bash
olah-cli -c configs.toml
```

The complete content of the configuration file can be found at [assets/full_configs.toml](https://github.com/vtuber-plan/olah/blob/main/assets/full_configs.toml).

### Configuration Details
The first section, `basic`, is used to set up basic configurations for the mirror site:
```toml
[basic]
host = "localhost"
port = 8090
ssl-key = ""
ssl-cert = ""
repos-path = "./repos"
cache-size-limit = ""
cache-clean-strategy = "LRU"
metadata-cache-ttl = 600
metadata-stale-if-error = 86400
hf-scheme = "https"
hf-netloc = "huggingface.co"
hf-lfs-netloc = "cdn-lfs.huggingface.co"
mirror-scheme = "http"
mirror-netloc = "localhost:8090"
mirror-lfs-netloc = "localhost:8090"
mirrors-path = ["./mirrors_dir"]
```
- `host`: Sets the host address that Olah listens to.
- `port`: Sets the port that Olah listens to.
- `ssl-key` and `ssl-cert`: When enabling HTTPS, specify the file paths for the key and certificate.
- `repos-path`: Specifies the directory for storing cached data.
- `cache-size-limit`: Specifies cache size limit (For example, 100G, 500GB, 2TB). Olah will scan the size of the cache folder every hour. If it exceeds the limit, olah will delete some cache files.
- `cache-clean-strategy`: Specifies cache cleaning strategy (Available strategies: LRU, FIFO, LARGE_FIRST).
- `metadata-cache-ttl`: Seconds a cached repo/revision metadata response (repo visibility probe, branch → commit resolution) is reused before revalidating against Hugging Face. Visibility depends on the caller's token, so it is only reused for the same caller. A single model startup can repeat these lookups thousands of times (per file, per worker) and exhaust the Hub's API rate limit (1000 requests / 5 minutes). With the default 600, each (repo, revision) costs at most one upstream call per 10 minutes; if the upstream fails or is rate-limited, the last known value is served instead of erroring. `0` disables reuse: every request revalidates (pre-v0.5.3 behavior).
- `metadata-stale-if-error`: Seconds a caller's last confirmed access to a repository may still be used when Hugging Face is rate-limiting (429) or unavailable (5xx, timeouts). Such requests are then served from the cache as in offline mode; if the cache cannot answer, the upstream error is passed on. File downloads always revalidate access, so this applies to them regardless of `metadata-cache-ttl`. `0` disables the fallback.
- `hf-scheme`: Network protocol for the Hugging Face official site (usually no need to modify).
- `hf-netloc`: Network location of the Hugging Face official site (usually no need to modify).
- `hf-lfs-netloc`: Network location for Hugging Face official site's LFS files (usually no need to modify).
- `mirror-scheme`: Network protocol for the Olah mirror site (should match the above settings; change to HTTPS if providing `ssl-key` and `ssl-cert`).
- `mirror-netloc`: Network location of the Olah mirror site (should match `host` and `port` settings).
- `mirror-lfs-netloc`: Network location for Olah mirror site's LFS (should match `host` and `port` settings).
- `mirrors-path`: Additional mirror file directories. If you have already cloned some Git repositories, you can place them in this directory for downloading. In this example, the directory is `./mirrors_dir`. To add a dataset like `Salesforce/wikitext`, you can place the Git repository in the directory `./mirrors_dir/datasets/Salesforce/wikitext`. Similarly, models can be placed under `./mirrors_dir/models/organization/repository`.

The second section allows for accessibility restrictions:
```toml
[accessibility]
offline = false

[[accessibility.proxy]]
repo = "cais/mmlu"
allow = true

[[accessibility.proxy]]
repo = "adept/fuyu-8b"
allow = false

[[accessibility.proxy]]
repo = "mistralai/*"
allow = true

[[accessibility.proxy]]
repo = "mistralai/Mistral.*"
allow = false
use_re = true

[[accessibility.cache]]
repo = "cais/mmlu"
allow = true

[[accessibility.cache]]
repo = "adept/fuyu-8b"
allow = false
```
- `offline`: Sets whether the Olah mirror site enters offline mode, no longer making requests to the Hugging Face official site for data updates. However, cached repositories can still be downloaded.
- `proxy`: Determines if the repository can be accessed through a proxy. By default, all repositories are allowed. The `repo` field is used to match the repository name. Regular expressions and wildcards can be used by setting `use_re` to control whether to use regular expressions (default is to use wildcards). The `allow` field controls whether the repository is allowed to be proxied.
- `cache`: Determines if the repository will be cached. By default, all repositories are allowed. The `repo` field is used to match the repository name. Regular expressions and wildcards can be used by setting `use_re` to control whether to use regular expressions (default is to use wildcards). The `allow` field controls whether the repository is allowed to be cached.

## BitTorrent (Optional)

Olah can optionally use BitTorrent swarms (PirateFace / OpenFace) as a verified secondary source for
model files. This feature is **off by default** and requires the optional extra:

```bash
pip install "olah[bt]"   # installs libtorrent==2.1.3
```

Without the extra, Olah behaves exactly as before — no BitTorrent code runs.

### How it works

- **First fetch always comes from Hugging Face.** On an eligible GET (LFS file, cacheable route),
  Olah enqueues a *background* acquisition job and streams the response from cache/HTTP as usual —
  the client never waits on BitTorrent and never receives unverified swarm bytes.
- The background job downloads the file via libtorrent, verifies its SHA-256 against the
  `lfs.oid` reported by the Hub, and records a per-block digest manifest.
- Later blocks/requests for that file (including after Olah cache eviction) are served from the
  verified local copy, with every block digest-checked before use; any failure falls back to HTTP
  transparently.
- Complete verified files can be seeded back until a configured ratio (see below).

### Configuration

Toggle in the dashboard (persisted, `POST /api/settings/bt`), or via environment variables:

| Env var | Values | Effect |
|---------|--------|--------|
| `USE_BT` | `true` / `false` | Locks the Use-BitTorrent toggle (invalid values fail startup) |
| `BT_SEED_RATIO` | `0`, `1`, `2`, `5`, `10`, `-1` | Seed-back target. `0`/off = no post-download seeding, `-1` = forever |

TOML keys (section `[basic]`): `bt-data-path` (default `./bt-data`, stored **outside** `repos-path`
so cache eviction never touches it), `bt-max-size`, `bt-listen-port` (default `6881`), `bt-dht`,
`bt-sources` (default `"pirateface,openface"`), `bt-catalog-ttl`, `bt-negative-ttl`,
`bt-seed-scan-interval`, `bt-seed-cleanup`, `bt-settings-writable`, `bt-worker-grace`,
`bt-fetch-timeout` (default `300`: seconds without download progress before a stalled active
fetch is failed as transient and retried later; progress resets the window, `0` disables).

Status/controls: `GET /api/settings/bt` and the dashboard section. No auth is applied to these
settings (assume a protected reverse proxy); set `bt-settings-writable = false` to make them
read-only.

### Operational notes

- **Single process only.** `--workers > 1` disables BitTorrent (each worker logs the reason).
  Two Olah instances sharing one `bt-data-path` are also refused (owner lock).
- **Docker:** map `6881/tcp` **and** `6881/udp` for swarm connectivity (the
  `docker/up` compose file does this, persists BT state on a `./bt-data` volume,
  and passes `USE_BT` / `BT_SEED_RATIO` through). BT needs an image built with
  the `olah[bt]` extra — see "Run with Docker". The engine waits
  `bt-worker-grace` seconds (default 5) at startup so multi-worker setups are
  detected and BT stays disabled there.
- **Privacy:** a running BitTorrent client exposes your IP to peers. Leech-time uploads to the
  swarm while downloading are inherent BitTorrent behavior; ratio `0` only disables *post-download*
  seeding.
- **Disk:** BT data lives next to (not inside) the Olah cache, so a fully cached file may exist
  twice on disk during seeding.
- Gated repositories (terms-required) are skipped; magnet-only listings are not accepted in v1.

## Future Work

* Administrator and user system
* OOS backend support
* Mirror Update Schedule Task

## License

olah is released under the MIT License.


## See also

- [olah-docs](https://github.com/vtuber-plan/olah/tree/main/docs)
- [olah-source](https://github.com/vtuber-plan/olah)


## Star History

[![Star History Chart](https://api.star-history.com/svg?repos=vtuber-plan/olah&type=Date)](https://star-history.com/#vtuber-plan/olah&Date)
