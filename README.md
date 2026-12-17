# choco

**CHORD Config Orchestrator** — monitors and manages [kotekan](https://github.com/kotekan/kotekan/) instances running on a cluster of nodes.

choco provides a web UI that shows the live status of every kotekan instance, detects when their configs drift from the desired state, and lets you push config updates. It talks to kotekan's built-in REST API, so no agent software is needed on the nodes.

Kotekan itself is deployed and managed on nodes by Ansible. choco only handles monitoring and config management.

Around that core, choco also fronts the observatory's companion services: header badges and `/service/<name>` pages for the **fpga_master** daemon (with start/stop controls) and the **power_db** power distribution boards (with per-channel and bulk power toggles), plus a family of timer-driven **jobs** — EOP broadcast, bad-feed flagging (bffs), the relay of the nightly gain calibration, visibility waterfall rendering, a current-sky map, and drift-scan sky maps with frequency as colour. A `/files` page reports what kotekan has written to disk and how the waterfall renderer is keeping up with it, and every node has a live pipeline view with buffer plots.

## Requirements

- Python 3.10+
- The site's reverse proxy with Authelia in front of choco, which signs people in (see [Signing in](#signing-in))
- Kotekan instances reachable over HTTP (default port 12048)
- graphviz (`dot`) — optional; renders the pipeline graph on node pipeline pages
  (without it the raw dot text is shown instead)

## Installation

Requires root (uses sudo internally):

```bash
git clone <this repo>
cd choco

sudo ./choco.sh install                   # install; prompts to overwrite existing configs
sudo ./choco.sh install --overwrite-configs  # overwrite configs without prompting
sudo ./choco.sh install --keep-configs       # keep existing configs without prompting
sudo ./choco.sh install --without-job <job>    # install no units for a job that another host runs
sudo $EDITOR /etc/choco/config.yaml  # edit server.proxy_auth + secret_key
sudo systemctl restart choco
```

This installs choco as a system service with the following layout:

| Path | Contents |
|---|---|
| `/opt/choco/.venv/` | System Python venv with choco installed |
| `/etc/choco/config.yaml` | choco configuration (chmod 600) |
| `/etc/choco/configs/` | Kotekan config files (nodes.yaml, group dirs, `.updatable/`) plus `pdb_map.csv` |

The install script also:
- Installs Python dependencies **pinned and hash-locked by `requirements.lock`** — pip runs with `--require-hashes`, and each pin lists the sha256 of every artifact PyPI serves for that version, so a deploy gets exactly the reviewed versions and refuses a substituted or tampered file even at the same version number (choco itself goes on top with `--no-deps`); regenerate the lock with `./choco.sh lock` after changing `pyproject.toml`, review the diff, and commit it. `./choco.sh audit` checks every pin (including pip itself, which is in the lock) against the latest PyPI releases and the OSV vulnerability database without changing anything — it exits non-zero if a pinned version has a known advisory, so it can run from cron or CI
- Symlinks the `choco` command-line client (the venv's `choco` console script; see JSON API below) to `/usr/local/bin/choco`; the daemon's entry point is `choco-server`
- Sets up iptables rules to redirect ports 443 -> 5000 and 80 -> 8080 (persisted via `iptables-persistent`)
- Installs and enables a systemd service that starts on boot and restarts on failure. The service runs as the `choco` account, not as root, with the systemd sandbox on (`jobs/choco.service`). The install stops if that account does not exist. It gives `choco` the `/etc/choco/configs/` tree, which choco writes, and makes `/etc/choco/config.yaml` mode 640, group `choco`. The self-signed certificate is in `/var/lib/choco/server/`
- Installs every job's units from `jobs/*/choco-*.{service,timer}` (EOP, bffs, calibration, waterfall, mapmaker, pointing, acqnotes, tracking, orbits, eventmap, dumpplot), enabling the services and starting the timers; every unit runs its script through `jobs/run-job.sh`
- Seeds `/etc/choco/config.yaml` (from the repo's local `config.yaml` or the template) and `/etc/choco/configs/` from the repo's `configs/` directory on first install, and each job's config (`<job>.yaml`, from `jobs/<job>/<job>.example.yaml`; the first `eop.yaml` takes its values from the `eop:` block of an older `config.yaml`); on subsequent installs, prompts whether to overwrite kotekan configs (use `--overwrite-configs` or `--keep-configs` to skip the prompt) and **never overwrites** the deployed `config.yaml`, edited job configs, or `configs/pdb_map.csv` — a diverged repo copy is staged as `config.yaml.new` / `pdb_map.csv.new` instead

Re-running `sudo ./choco.sh install` is safe — **it never overwrites a deployed `/etc/choco/config.yaml`**. Before it restarts anything, it loads that config with the new code. If the config has a key that the new version no longer accepts, the install stops and names the key, and the running choco is not touched. On first install the config is seeded from the repo's local `config.yaml` (or the template) with `configs_dir` rewritten to `/etc/choco/configs`; on later installs, if the repo copy differs from what's deployed, the incoming version is staged as `/etc/choco/config.yaml.new` for manual merging and the deployed file is left alone. Kotekan configs prompt before overwriting; `configs/pdb_map.csv` — the master PDB channel map, which may be the only authoritative record of that wiring — is excluded from that overwrite entirely and gets the same seed-once-then-stage-a-`.new` treatment as `config.yaml`; iptables rules are deduplicated. The unit files in `jobs/` are the source of truth for the services' limits: the install removes any `systemctl set-property` override on a choco unit (a memory line raised at runtime, say) and prints what it held, so a value meant to stay goes into the unit file. The venv is pruned to the lock as well: a package the lock no longer names is uninstalled, since pip never removes a dependency choco dropped, and `./choco.sh audit` lists such leftovers, with their advisories, until an install removes them.

### Service management

```bash
sudo systemctl status choco        # check status
sudo systemctl restart choco       # restart after config changes
sudo journalctl -u choco -f        # follow logs
```

### Running manually

```bash
./choco.sh run                     # run locally for development (extra args forwarded)
```

### Development

The install script creates a local `.venv` with an editable install, so code changes in the repo are picked up immediately:

```bash
./choco.sh run                     # run local code against config.yaml
./choco.sh develop                 # loopback-only dev instance: no auth, no TLS, dev/ configs
./choco.sh test                    # run tests (extra args forwarded to pytest)
./choco.sh test -k test_kotekan   # run specific tests
```

Every static asset is vendored under `choco/static/` — Pico CSS, htmx, idiomorph, Sortable and the IBM Plex Sans / Plex Mono fonts (`static/fonts/`, SIL OFL) — so a page never loads anything from an outside host. The site's own stylesheet is `static/choco.css`; its design rationale is in [docs/design/ui.md](docs/design/ui.md).

## Configuration

choco is configured via a `config.yaml` file and a config directory containing node/kotekan YAML files.

### `config.yaml`

The install script seeds `/etc/choco/config.yaml` from [`config.yaml.template`](config.yaml.template), which documents every key. The sections are:

| Section | What it configures |
|---|---|
| `server` | bind address, port, `secret_key`, TLS cert/key or self-signed fallback, HTTP redirect port, `ssl`, `dev_auth` |
| `configs_dir` | the config directory below |
| `upstream` | the config library's GitHub upstream: `kotekan/kotekan` at `chord`, `config/chord` mirrored into `chord/` by the `/configs` pull button and `choco config pull`; `enabled: false` hides it |
| `kotekan` | REST timeout for node calls |
| `sync` | `poll_interval`, `restart_timeout`, `max_concurrent_pushes`, `max_retry_interval` |
| `fpga_master`, `pdb` | the two hardware monitors: host, port, timeout, `control`; `pdb.map_file`, `pdb.kotekan_group` |
| `fengine_service` | the F-engine service on crs-control (host, port, timeout). choco reads the crate supply and the state of fpga_master's supervisor from it and shows them on `/fpga`. When it is set, choco also reads and controls fpga_master through the service, and does not use `fpga_master.host` and `port`; `/fpga` becomes a dashboard with the supply's controls (`control: false` removes them). Optional |
| `gnss` | the transit forecast's source (host, port, timeout) and `min_quiet_s`, the shortest quiet window offered for a gain measurement |
| `state_dir` | where the jobs keep state (`/var/lib/choco`, systemd's `StateDirectory`); choco reads each job's files there by name |
| `eop`, `bffs`, `calibration`, `waterfall` | optional: each job's `service_unit` for its badge; `bffs.control` (clickable element grid); `waterfall.ttl` and `timezone`.  Every default is the shipped value, so the blocks can be left out |
| `mapmaker` | the drift-scan map job's `service_unit`; its state and PNGs are read from `<state_dir>/mapmaker/` |
| `vis_files` | the data roots `/files` scans, `baseband`, the merged baseband dumps' root, `baseband_raw`, the triggered dumps' root, `baseband_beams`, the root of the triggered dumps of the beams, `baseband_dumps`, the HDF5 files that the [dumpfile job](#dump-files) makes of the raw dumps, `calibration`, the nightly calibration's product directory (one line on the page for the gains of every night), and `archive`, the transfer host's verify socket whose listing (polled every `interval`) says what the remote archive holds of one root and of the dumps |

`config.yaml` contains secrets and is chmod 600. Only `config.yaml.template` is checked into the repo.

#### Signing in

choco has no login of its own.  It is reached at `https://ctc.chord-observatory.ca/choco/`, where the site proxy's Authelia signs people in (FreeIPA account and second factor) and passes the user and their groups on; `server.proxy_auth` names the proxy (its address and a shared secret) and `write_groups` the FreeIPA groups that may change things — anyone else is read-only.  The hosts in `server.trusted_hosts` (choco itself, chive) are signed in by address, and the jobs and the CLI use the loopback API.  If the site is down, anyone with ssh access to choco can tunnel to it and is signed in as localhost: `ssh -L 5000:127.0.0.1:5000 choco`, then `https://localhost:5000/`.  See [docs/design/auth.md](docs/design/auth.md).

Two startup-time guardrails protect the session: `server.secret_key` may not be a placeholder or shorter than 16 characters (it signs the session cookie, so a guessable key is a login bypass; `choco.sh install` generates one), and the session cookie is issued `Secure` (when `server.ssl` is on), `HttpOnly` and `SameSite=Lax`.

### Config Directory

The config directory (`/etc/choco/configs/`) is the source of truth for which nodes choco manages and what their base configs are.

```
/etc/choco/configs/
├── nodes.yaml          # Node registry
├── vars.yaml           # (optional) Shared Jinja2 template variables
├── pdb_map.csv         # Master dish-input <-> PDB channel table (deployment data)
├── .updatable/         # Per-node updatable config overrides (JSON)
│   └── cx/
│       └── cx27.json   # Updatable values for cx27
├── cx/
│   └── cx27.yaml       # Base kotekan config for cx27
└── recv/
    └── recv1.j2        # Base kotekan config (Jinja2 template)
```

#### `vars.yaml` - Shared template variables

An optional YAML mapping. Each top-level key is a variable the library's templates can use as `{{ name }}`. Edit it by hand for a value every node shares and no job keeps. A change re-renders every node, and the sync loop restarts a node whose rendered config changed (`choco config put --pause vars.yaml <file>` pauses them first). `dish_coelev_deg` is written by the [pointing job](#dish-pointing) from the site's angle table: do not edit it by hand, the next run puts the table's value back. The job writes the file with a header that says so and keeps every other line as it found it.

#### `nodes.yaml` - Node Registry

Defines the kotekan instances choco should monitor, organized into groups. Each node's base config lives at `<group>/<node>.yaml` (or `.j2`):

```yaml
groups:
  cx:
    cx27: {host: cx27.site.chord-observatory.ca, port: 12048}
    cx42: {host: cx42.site.chord-observatory.ca, port: 12048, started: true}
  recv:
    recv1: {host: recv1.site.chord-observatory.ca, port: 12048}
```

The optional `started` field is a pre-discovery default for the desired runtime state. On startup, choco polls every node and **preserves whatever kotekan is actually doing** — reachable nodes that are running come up with `started=True`, idle ones with `started=False`, and unreachable nodes fall back to `started=False`. The `nodes.yaml` value is overwritten by this observation. The started state can also be set at runtime via the dashboard or the JSON API. A node in normal mode keeps that value across a choco restart (see the mode control); for a node in another mode the discovery pass runs again.

#### Per-Node Config Files

Each file at `<group>/<node>.yaml` (or `<group>/<node>.j2`) contains the base kotekan config for that node. All base config files are rendered through Jinja2 using variables from `vars.yaml` (if present) to produce rendered configs, which are then merged with any updatable overrides to form the desired config that gets pushed to kotekan as JSON.

For example, a Jinja2 template `cx/cx27.j2` might reference shared variables:

```yaml
num_elements: {{ n_elem }}
log_level: info
```

These files can be edited directly on disk - choco compares file mtimes on every sync tick and picks up edits within one poll interval (5 seconds by default).

#### Updatable Config Overrides

Kotekan configs can contain updatable blocks - sections marked with `kotekan_update_endpoint` that can be changed at runtime without restarting kotekan. When updatable values are set (via the web UI or by editing files on disk), they are stored as JSON files under `.updatable/<group>/<node>.json`:

```json
{"updatable_config/gains": {"start_time": 1234, "coeff": 1.0}}
```

When a config is pushed, stored updatable values are merged into the rendered config to produce the desired config, which is sent to kotekan so it boots with the correct values immediately. These files are also picked up when edited on disk, triggering a push of the updatable values to the running kotekan instance (without a restart).

#### `pdb_map.csv` - Master PDB Channel Map

Which power channel feeds which dish input. One CSV, hand-maintained, alongside `nodes.yaml`:

```csv
# Blank lines and #-comments are ignored, so keep section headings here.
spi_bus,board,chip,channel,dish_input,amplifier,notes
0,0,A,0,A1X,AMP-0000,
0,0,A,1,A1Y,AMP-0001,
```

`spi_bus,board,chip,channel` is the power_db channel address (`chip` is `A` or `B`, `channel` `0`–`7`); `dish_input` is the kotekan `dish_inputs` label (`correlator_input` and `label` are accepted as column aliases for older tables); `amplifier` and `notes` are free text shown on the page. Rows are validated one at a time — a bad address, a missing label, or a duplicate address is reported on the PDB page with its file line number and skipped, so one typo costs one channel rather than the whole table. Edits are picked up on the next page render, no restart needed.

This is the **single authority** for that wiring: it labels the `/power/analog` grid, is served at `/api/pdb/map` (where bffs's `power` source reads it instead of keeping its own copy), and is cross-checked against a kotekan group's `dish_inputs` table — set `pdb.kotekan_group` to pick the group, otherwise the first group in `nodes.yaml` is used. Read that cross-check after every edit; it is the only thing that will tell you the table has drifted from what kotekan believes.

Because there may be no upstream source for this wiring, **treat the deployed copy as data, not as something the repo can regenerate**. `choco.sh install` seeds it once and then never replaces it — not even with `--overwrite-configs` — staging a differing repo copy as `pdb_map.csv.new` for you to merge by hand. Back it up with the rest of `/etc/choco`; the copy in the repo is a starting point, not a backup.

## Running

After installation, choco runs as a systemd service. Open it through the site proxy (`server.proxy_auth.public_url`); see [Signing in](#signing-in).

To run manually (e.g. for debugging):

```bash
sudo systemctl stop choco
sudo -u choco STATE_DIRECTORY=/var/lib/choco/server /opt/choco/.venv/bin/choco-server /etc/choco/config.yaml
```

Run it as `choco`, as the service does. A run as root can leave root-owned directories in `/etc/choco/configs/` that the service cannot write. The next `choco.sh install` gives them back to `choco`.

## Web UI

### Menu

Every page (for logged-in users) carries the menu at its left: the CHOCO mark, the pages in six groups — Instrument (X-engine, Switch, F-engine), Power (Analog power, Rack power), Positioning (Earth orientation, Dish pointing, GNSS transits, Satellite orbits), Calibration (Bad feeds, Gain calibration), Data (Acquisitions, Tracking beams, Incoherent beam, Triggered dumps, Sky maps, Stellarium) and Config (Config library, Node registry, choco); the CHOCO mark is the front page — and at its foot the operator's name (how many others were active in the last ten minutes, with who and where in its tooltip), logout and the theme toggle. The current page's item is marked. An item with a monitor or a job behind it is that service's status tag: in a nominal state it shows only its label and a coloured dot — the word (`all up`, `ok`, `running`) lives in its tooltip — and is tinted only when something is degraded or failed, so a healthy instrument is a quiet column and the eye lands on what needs attention. Below 1024 px the menu is a bar above the page and the items open from a three-bar button; `?wall=1` on the front page hides it. The tags:

- **X-engine** — cluster roll-up linking to the `/nodes` dashboard: green when every node is started, red when every node is down, yellow for anything between; the tooltip carries the started/idle/down/maintenance counts.
- **F-engine** — colour-coded readout from the `fpga_master` daemon. Green when `/status` responds and `/get-frame0-time` parses (timing is good); yellow when `/status` is reachable but timing can't be read; red when the daemon is unreachable; grey when no `fpga_master` block is configured. The tooltip carries the host, last-seen, error, and current `frame0_ns`.
- **Analog power** — the power_db power distribution boards and the dish supply. Green when `/status` responds and `/channel_states` decodes (the tooltip shows how many channels are powered) and the dish supply, when Prometheus reports it, is on; yellow when the controller is up but channel states can't be read, or the dish supply reports a fault, its output off or no answer; red when the controller is unreachable; grey when no `pdb` block is configured. Links to `/power/analog`.
- **Switch** — the switch and the X-engine NICs (`instrument` block): green when every source answers, the switch numbers are fresh and every link in `wiring.csv` is up and carrying traffic; yellow when a source does not answer, the switch monitor is stale or a wired link is down, idle or erroring (the first problem is in the tooltip); red when no source answers. Absent when no `instrument` block is configured. Links to `/switch`.
- **GNSS transits** — the GNSS transit forecast (`gnss` block: kvand's gnss-fengine service on cx40, port 12070). Green when a forecast under 15 minutes old is held and its boresight agrees with the array's pointing; yellow `stale` when the service's forecast has not been refreshed (it refreshes every 5 minutes), yellow `degraded` when the answer is not the schema choco reads or the forecast's boresight differs from the pointing job's array value (the forecast is computed for a fixed boresight, so this is the one way it is silently wrong); red when the service is unreachable (the last forecast is kept and shown with the error). While the forecast is `ok`, the tooltip says whether the sky is quiet now, the next transit, the next quiet window long enough for a gain measurement and how many passes the latest refresh predicts that the one before did not, inside its own horizon (a refreshed TLE, not the far end every refresh adds). A forecast in any other state offers no advice: the F-engine page's gains card then says why instead of naming a window. Links to `/transits`.
- **Satellite orbits** — health of the [orbits job](#satellite-orbits). Green (`ok`) when every source that was due answered; yellow `degraded` when a source failed or refused (the tooltip names it and gives the reason), yellow `stale` when no source has been asked for 25 hours (the timer has stopped); red on a config error. Links to `/service/orbits`.
- **Earth orientation** — health of the EOP broadcast job. Green (`ok`) when the last run succeeded and the EOP state file is fresh; yellow `degraded` when the run couldn't do its job for external reasons (fpga_master unreachable for `frame0`, IERS download down, choco not accepting); yellow `stale` when the state file is older than ~25 hours (the job rewrites it on every successful daily run); red `failed` for config errors or bugs; grey when the unit has never run.
- **Bad feeds** — health of the bffs feed-flagging job (`choco-bffs-flag.service`). Green `ok`, yellow `degraded` when flagging ran with reduced coverage or couldn't run for external reasons (no/stale kotekan data, nodes or choco unreachable), red `failed` for config errors. The state-file mtime is "last change" in the tooltip but doesn't age the badge, since bffs only rewrites its state when the bad-feed list changes.
- **Gain calibration** — health of the calibration job (`choco-calibration.service`), which sends the nightly pipeline's gains to kotekan. Yellow `degraded` means the product directory or choco was unavailable; red `failed` means a real error (bad gains included). Gains that kotekan already has are withdrawn when the F-engine is started again or its digital gains change: the live beams are then blank until the next night's gains, and the job's page says so. Gains that are checked and not sent (an F-engine start after the transit, changed digital gains) leave the job `ok`, with the reason on its page. The state-file mtime is "last calibration" in the tooltip but doesn't age the badge, since a night without gains (a restart in the window, no data) is normal.
- **Sky maps** — health of the drift-scan map job (`choco-mapmaker.service`). Yellow `degraded` while no calibrator transit has been seen yet (nothing can be imaged without gains) or a root is unavailable; red `failed` for config errors.
- **Stellarium** — a plain link to the public sky page on GitHub Pages (`https://chord-observatory.github.io/chord-stellarium/`, repo `chord-observatory/chord-stellarium`; not part of choco; the site proxy's `/observatory/` redirects there too): the sky above the dishes at any time, with the beam, the sources and the pulsars. It replaced the skymap job's strip plot in 2026-11.
- **Acquisitions** — the data roots (`vis_files.roots`, `vis_files.baseband` and `vis_files.baseband_raw`, NFS mounts) and the waterfall renderer that reads them (`choco-waterfall.service`), one tag showing whichever half is worse: the mounts' word (`degraded` when only some roots answer a one-entry `readdir`, `down` when none do) or the renderer's, prefixed so it cannot be misread (`waterfall degraded` when an input was unavailable, `waterfall failed` for a renderer bug). The tooltip carries both halves. Links to `/files`, where the renderer's status, state file and journal sit below the scan.

Six status tones carry meaning throughout the site — green ok, red down or failed, amber degraded, blue in progress, amber maintenance, grey unknown or idle — as tinted rectangular tags, switches and grid cells; colour never stands alone, a word or glyph always goes with it. Job health combines the unit's `Result` and `ExecMainStatus` from `systemctl show` with the job state file's mtime — no timestamp parsing. All jobs share one exit-code convention: **0 = ok, 2 = degraded (the job is fine, a dependency or input wasn't — retries self-heal), 1 = failed (config error or bug — needs a human)**. The strip is refreshed every 30 seconds via htmx; the FPGA poller runs as a single gevent greenlet on the same cadence.

### Service pages

**Clicking a job's item** opens its detail page at `/service/<name>` (`choco`, `eop`, `bffs`, `calibration`, `mapmaker`, `pointing`, `orbits` — an allowlist, not arbitrary units; `/service/waterfall` redirects to `/files`, the renderer's home, `/service/tracking` to `/beams`, `/service/fpga` to `/fpga` and `/service/pdb` and `/service/power` to `/power/analog`). Each job page shows the unit's last result, the timer's last/next run, a summary from the job's state file — the current bad-feed list and recent transitions for bffs, the EOP table's time span, for calibration what the last run did and why, the pipeline's last run on the calibration host, the last night's gains and the copies kept, plus the newest gains in the live plot panel — and the unit's recent journal lines (`journalctl -u <unit>`, auto-refreshed, 50–1000 lines), so a red badge can be diagnosed without leaving the browser. Every service page's status block refreshes itself every ~5 s while the page is open (the journal refreshes every 30 s). The FPGA page (`/fpga`) shows the monitor's live view of the `fpga_master` daemon (health, run state, `frame0`, last start result, the crate and a table of its boards: sample age, core and rail temperatures, QSFP, clock, overflow counts) plus **Start/Stop controls**: Start hands fpga_master its own launch config (initialization runs in the background; the state block follows the progress), Stop waits out the F-engine shutdown in the background. Both ask for confirmation and are logged with the requesting username; set `fpga_master.control: false` to hide them. A **Recent actions** table on the page records each start/stop with who requested it and the outcome (a stop shows up first as in-flight, then as its completion) — note that fpga_master acknowledges a start before checking its state, so starting an already-running F-engine is a silent no-op whose "already started" verdict appears under *Last start result*. The page warns that a restart assigns a new `frame0`, which kotekan and the EOP table are anchored to. The Power group is two pages. Rack power (`/power/rack`, its item the PDU's state as Prometheus last read it) carries the PDU outlets and the inlet. Analog power (`/power/analog`) carries the PDB grid, the Keysight dish supply behind it and the master channel map with its cross-check against kotekan's `dish_inputs` (rendered once per load: the cross-check renders a kotekan config). The grid draws the PDB channels two ways, switched between the summary facts and the grid: **Bulkhead** shows them as they come through the bulkhead into the computing chamber — the frame as mounted, boards 15 to 8 across the top reading chip B then A with channel 0 at the top, boards 0 to 7 below reading A then B with channel 7 at the top — with **bulk power buttons** for a chip (at the foot of its column) and for a whole SPI bus (in the bus heading); **Dishes** shows them as the dishes stand in the field — rows A to H, columns 01 to 08, X and Y per dish, the RFI antennas a row of their own — with **row power** buttons that switch one polarization of a whole row (the row's channels come from the channel map, never from the browser). Every cell is itself a toggle. All of it is logged with the requesting username, and `pdb.control: false` makes the grid read-only. Writes go over htmx and swap the grid in place, so the page never reloads or jumps; the outcome appears as a notice above the grid and stays there until the next action. A single-channel toggle asks for confirmation once per browsing session; **every** bulk write asks each time (a bus-wide power-up is hundreds of amplifiers at once). A toggle re-reads the chip's output register immediately before writing (other tools can also drive the controller), writes the changed byte, and confirms with a fresh read — if the state changed underneath, it reports the conflict instead of retrying. Bulk writes work the same way, one whole-byte write per chip, skipping chips already in the wanted state; if some writes fail the rest still go out and the message names what didn't take.

Below the grid, the page shows the **master channel map** — the dish-input ↔ power-channel wiring table (`configs/pdb_map.csv`, a CSV alongside `nodes.yaml`). Its `dish_input` values label the grid cells, so a channel reads `● A1X` rather than just `on`. choco re-reads the file whenever it changes and **cross-checks it against the `dish_inputs` table of a kotekan group's config** — the same table kotekan indexes its bad-input mask with — reporting dish inputs kotekan knows but the map doesn't place, rows naming feeds kotekan doesn't have, and any dish input claimed by two channels. Bad rows in the CSV are listed and skipped rather than taking the page down. The deployed copy is **treated as data, not as a repo artifact**: since there may be no upstream source for this wiring, `choco.sh install` seeds it once and then never replaces it — not even with `--overwrite-configs` — staging a differing repo copy alongside as `pdb_map.csv.new` for manual merging, exactly as it does for `config.yaml`. Back it up with the rest of `/etc/choco`. The table is served as JSON at `/api/pdb/map` (with the cross-check attached), which is where bffs's `power` source reads it from, so the file is the single authority instead of every consumer keeping a copy.

The incoherent beam page (`/incoherent`, the Incoherent beam item; the old addresses `/beam` and `/triggering` redirect to it) shows the incoherent beam: the summed power of every feed, which kotekan's pulse search (`IncoherentBeamSearch`, on the receiver node) reads. At the top is the list of the newest events: the search's candidates that passed the intensity dump cut or have no flag, from the end of the stage's `candidate_file`. Beside the list (below it in a window narrower than 1280 px) is a small copy of the [event map](#event-map); a click on it opens the full map. Below them is a live waterfall of the samples as the search sees them, after the raw data mask: frequency across, time down, the newest row at the top, one row per 42 ms. The colour scale is afmhot or inferno. The normalization is histogram (the default: the colours are spread evenly over the bins on the screen), linear (0.5th to 99.5th percentile), log (to the largest value, with the low end stretched) or fixed (−2 to +6 σ). A masked bin has the same colours, darkened by the slider beside the key (from black to no darkening): it shows the samples as they were before the mask. A blank bin has no data. The stage writes the last 20 s to its `waterfall_buf` on every search pass and the page asks for the rows it has not drawn about three times a second, so no row is skipped while the page is open; if the browser was away for longer than 20 s, the page draws a line and counts the rows it missed. The page needs a kotekan build and a `recv.j2` that have `waterfall_buf`; without them it says so.

The triggered dumps page (`/triggers`, the Triggered dumps item) lists the baseband dump triggers that choco relayed (`baseband_trigger`), newest first, with the refused ones. For each forwarded trigger it shows the number of nodes that answered with files, the files that arrived of the number they said they would send, the plot of the dump that the [dumpplot job](#dump-plots) made, and the size of the one file that the [dumpfile job](#dump-files) made of it. A trigger with `beamformed` shows *beams* and the beams it asked for. Its Files cell shows the files that arrived and the frequencies that the nodes named, because the receiver writes the frequencies of an event into one file. It has one plot for each beam. Below the list are the newest plot and the job's status. The Acquisitions page lists the dumps on disk.

The transit forecast (`/transits`, the GNSS transits item) is what the gnss-fengine service predicts for the next two hours: when a GNSS or GuoWang satellite is inside the transit radius of the boresight, which of the five F-engine lobes it lights, and the quiet windows between (no satellite within the quiet radius, the Sun and the bright sources away from the beam). The page leads with the sky now and the next transit, then the quiet windows at least `gnss.min_quiet_s` long that are still ahead — when to measure the F-engine's digital gains, which is what the forecast is for — then a timeline, one lane per band, with the passes as bars (filled inside the transit radius, dashed when only near) over the quiet windows, and every pass in a table, every time in UTC and in the site's zone (`waterfall.timezone`, the zone the waterfall viewer uses). It refreshes every minute; the forecast's own refresh is every five, and the facts say when it was made and what it added since the one before. The FPGA page's gains card carries the next quiet window as one line. Grafana holds the history (the *GNSS F-engine gains and transits* dashboard; Prometheus scrapes the service itself).

### Instrument (`/`, the front page)

The front page is the signal path as a flowchart, from top to bottom: the power (the dish supply, the PDB controller and the rack PDU), the feeds (each dot filled when its PDB channel is on, red when bffs flags it), the CRS boards, the Dell switch, the X-engine nodes, the data network (the Dell again, the Arista, and the GNSS node), the receivers and the files. A gutter on the left gives each stage its state, linked to its page. Each board has a column: its eight feeds by label (ADC 0–7), its crate slot, and the switch port that receives it. The slot card is the board as fpga_master sees it (hover for its serial, temperatures, QSFP and clock); it is grey, with the reason, when fpga_master is down or has no current samples for it. The link below the card is the switch port's rate. Each NIC port has a column below the switch, and a node card spans its two ports: status, kotekan branch and outlet power; it links to the node's pipeline page. Beside the X-engines, the control column: CHOCO (configs), EOP (the Earth-orientation table) and BFFS (the bad-feed flags, with its loop from the files). Under the files, the processing lane: the waterfalls, the acquisition notes, calibration, the map and the transfer to Fir (chord-sysops' `kotekan-vis-transfer` timer on the transfer host, read from Prometheus and judged by the thresholds of its Grafana alerts: red at two failed runs in a row, yellow when idle with no success for 2 h or when one run has gone 12 h). The Files page's Transfer column says how much of each directory Fir holds. Each card carries its badge's state and one fact; hover for why a job failed. The switch shows the total rate through it. Each link carries its live rate in Gb/s, wider for more, drawn solid when healthy, dashed when degraded and dotted when down; hover for the details. The tables are on their own pages. `/switch` has one row per board link (crate slot, feeds, switch port, link, signal detect, FEC lock, optical receive power when the switch monitor exports it, rate, FEC and error counts), one row per X-engine link end to end (what the switch port sends, then what the NIC receives, with missed packets, ring-full drops and errors), the ports the wiring table does not name, and the state of `wiring.csv`. `/nodes` carries each node's server: node_exporter, iDRAC and power supplies, inlet, CPU and GPU temperatures and outlet power, from Prometheus every 30 s. `/power/analog` carries the dish supply, `/power/rack` the PDU outlets. These pages refresh every 5 s while they are open (the Prometheus figures every 30 s). `/?wall=1` shows the diagram alone, without the chrome, for a wall display. The page replaced the services table (2026-10-26); the menu links every service page.

choco reads all of this read-only, from the devices where it can:

- **kotekan** on each node: `/metrics` for the NIC counters (rates from successive readings, every poll).
- **The Dell switch** (`instrument.switch_snmp`; boards to X-engines) over SNMP v2c with net-snmp's `snmpbulkwalk` and `snmpget`: link state and counters every poll, port speeds and optical receive power every 30 s. Rates are over about 60 s, because the switch refreshes its counters irregularly.
- **The Arista's eAPI** (`instrument.switch_eapi`; the Dell to the receivers), given an account whose role allows only `show`; choco refuses any other command. The link state and counters every poll; the error counters, the PHY (signal detect, FEC lock and codewords) and the optics every 30 s. Without the account, the Arista comes from Prometheus.
- **node_exporter** on every kotekan host and on the transfer host (`vis_files.archive.host`), port 9100, every 30 s: whether it answers, the network rates, and on the transfer host the transfer job's series. node_exporter must allow choco's address (chord-sysops `node_exporter_allowed_sources`).
- **The rack PDU** (`instrument.pdu`) over SNMP v2c with net-snmp's `snmpbulkwalk` (the `snmp` package), every 30 s: each outlet's and the inlet's active power. An outlet labelled with a host's name belongs to that host; `arista` is the switch and `f-engine` the crate.
- **The dish supply** (`instrument.dish_supply`) through its exporter on the Grafana host, every 30 s: the supply's SCPI socket takes very few sessions, so the exporter holds the one and serves both Prometheus and choco, live. It answers only for its configured supplies.
- **Prometheus** (`instrument.prometheus_url`), every 30 s, only for the Arista while choco has no switch account: the switch monitor's `switch_interface_*` (selected by `instrument.switch_instance`). choco does not read the iDRACs.
- **choco's own monitors**: the PDB controller (power_db), fpga_master, and each node's kotekan `/version` for its branch and commit.
- **kotekan's config** (the group in `instrument.kotekan_group`, else the first): `dish_inputs` and `crs_board_remap` place every feed on a board and an ADC; a board listed in `missing_source_ids` shows as silent, not as a fault.
- **`wiring.csv`** beside `nodes.yaml`: which switch port receives which crate slot (`?`: a board, slot not recorded), which switch port feeds which node NIC port, and which other device (a node without a `nic_port`) is on a port (`switch_port,crate_slot,node,nic_port,notes`, and `peer_port` for the other end of a link between the two switches; bad rows are listed and skipped). Nothing on the network reports this wiring, so the page checks the table against the live numbers instead: a switch port that sends a different packet rate from the NIC port the table puts behind it is flagged. Like `pdb_map.csv`, the deployed copy is deployment data: `choco.sh install` seeds it once and stages a differing repo copy as `wiring.csv.new`.

A board or NIC port counts as idle below 1000 packets/s. A NIC is flagged for drops when it misses or drops more than 1 in 10⁴ of its packets (healthy ports miss a few per second out of 1.5 Mpps).

### Dashboard (`/nodes`)

The **X-engine** item leads to the dashboard at `/nodes`, one table per group with live-updating columns: node name, the mode and start controls, three states (status, config, updatable), version (the version string opens the build details), the file when a group's nodes differ (a group that renders one file names it once in its heading), and Pipeline/Node buttons.

Status tags say what kotekan's process is doing:
- **started** (green) — kotekan is running
- **idle** (grey) — kotekan is reachable but not running (ready for `/start`)
- **syncing** (blue) — config push in progress (kill → restart → start)
- **starting** (blue) — kotekan is building the pipeline after a start; choco waits for it. Only builds that start the pipeline on a thread of its own report this; older builds answer nothing while they start, which reads as down.
- **down** (red) — kotekan is unreachable
- **unknown** (grey) — not yet polled or state indeterminate

When what you asked for differs from what is true — **start** chosen but the node down, or **idle** chosen but the node still running — a muted *wants started* / *wants idle* note sits beside the tag, and the worker's last error under it.

Config tags say whether kotekan runs the base config the node's file renders (the live `/config` with its updatable values stripped, against the file's; the worker compares them at every read, in maintenance every 30 s):
- **ok** (green) — it does
- **differs** (yellow) — it runs another config. In maintenance, lifting restarts it onto the file. In normal mode choco restarts it on its own, so a lasting *differs* is a failed push; the status line says why.
- **bad file** (red) — the file does not render; the message is in the tooltip
- **own** (violet) — in development the file does not apply
- **pushing** (blue) — a push is in progress
- **none** / **unread** (grey) — kotekan is not running, or its config has not been read yet

Updatable tags say whether kotekan runs choco's updatable values, the panel below summed up per node: **ok**, **differs** (the tooltip names the endpoints; in maintenance choco pushes nothing, in development only its stored values), **bad store** (the node's `.updatable` file does not load, so nothing is pushed), **none** (the file renders no updatable block) or **unread**. Hover a tag for the detail; the node page prints it beside the tag.

Each node also has two controls, each a row of word buttons with the current one filled in:

- **Mode** — three words:
  - **normal** (blue): choco keeps the node on its desired config — it starts and kills kotekan as the start control says, restarts it when the running config drifts from the file, and pushes its stored updatable values.
  - **maint** (amber): choco observes the node but never writes to it (no `/start`, no `/kill`, no updatable POSTs). Useful when an operator is intervening on a node manually. **Every node is put in maintenance** by a registry save; lift it (per node, per group, or for the whole cluster) when you're ready for choco to reconcile drift. A restart of choco changes no mode: each node returns to the mode it was in. choco never restarts a running kotekan because choco itself restarted. If a node that returns to normal runs another config than its file renders, or runs when it was set idle, choco puts it in maintenance instead and shows why under the node's status (**held: …**); lift it when you have looked. A node that was started and is found idle is started. A node whose host, port or config file was changed in `nodes.yaml` while choco was not running starts in maintenance.
  - **dev** (violet): the node runs a config choco did not render — a developer's build, started by hand. choco never starts or kills it and ignores its config file; what it keeps current are the node's stored updatable values (the bffs flags, the EOP table, overrides), pushed to the endpoints the running config has, as long as the stored value's fields fit the running block. Nothing else is pushed: a switch the library sets stays as the developer left it.

  Lifting maintenance returns a node to its *resting* mode: normal, or development where `nodes.yaml` declares it (`development: true`, the **dev** box in the registry editor). A node leaves development only into maintenance, never straight to normal: normal would restart the developer's kotekan onto the library within a poll, so the operator lifts maintenance knowing what it starts. A declared development node is never offered normal, in any mode; it returns to production when the declaration is removed from `nodes.yaml`.
- **Start** — two words, **start** (green) and **idle** (grey): the desired runtime state. When choco starts, a node that returns to normal keeps the value it had; for every other node choco sets it from what kotekan reports. In normal mode the control then decides whether choco keeps kotekan running (start) or kills it and starts nothing (idle).

Each scope (group heading, dashboard header) has the same controls, as words, for every node in scope at once: *mode* — **normal** lifts maintenance, each node in it returning to its resting mode and nodes in development staying; **maint** puts them all in maintenance, development included; **dev** puts them all in development — and *start* — **start** sets them all started, **idle** sets them all idle.

The dashboard table refreshes itself every 2 seconds via htmx polling - no need to refresh the page.

Below the tables, **Updatable config** has one row for each updatable endpoint that a node's config renders:

- **Desired value** — the value choco pushes: the library's block, with the node's stored override merged over it. When the nodes differ, each value has its own line, with the nodes that have it.
- **Set by** — `library` when no node has an override; `override`, with the nodes, when some do. An endpoint that a job pushes names the job (Earth orientation, Bad feeds, Gain calibration) and links to its page.
- **Live** — one tag for each node, from the last read of its kotekan's `/config`. Green: the node runs the desired value. Amber: it runs a different value, or its running config does not have the endpoint (the tooltip gives the live value). Grey: there is no current read (kotekan is not running, or the read failed). Blue: kotekan runs an endpoint that its config file does not render.

choco reads `/config` from a node in maintenance every 30 s, and does not write to it. Thus, before you lift maintenance, you can see which desired values the node does not run. A node in development is desired only its stored values, on the endpoints its own config has; a stored value whose fields the running block cannot take is shown amber with the reason, and is not pushed. The panel refreshes every 5 s.

- **Set** — queues a value on every node that has the endpoint (its file renders it, or, in development, its running config has it), as that node's override; the sync loop then pushes it, and the Live tags show it land. **on** / **off** set a switch (`valid_at_time_ns: 0` rides along where the block has it); **edit** opens a form with the current desired value as JSON, for any endpoint; **library** drops the stored overrides, after which a node keeps its value until it restarts or you set one. A node whose block cannot take the value's fields is skipped and named. An endpoint a job pushes (the bffs flags, the EOP table) has no control: the job would overwrite a hand value on its next run. To change a value on one node, use the node's page.

### Node page (`/nodes/edit/<group>/<node>`)

Click **Node** on a dashboard row for the node's page: host, the two switches, the live status with the config and updatable states and their detail, version, branch, commit and last-seen facts (polled every 2 s), and which config file it renders — with an **Edit config** button into the config library — then:
- **Config** — a selector for the library file this node renders (blank means its own `<group>/<node>` file). **Apply** rewrites `nodes.yaml` and rebuilds the registry, which pauses every node in maintenance until you lift it. The file's text is edited in the library, not here.
- **Actions** — **Re-push current** kills and starts the node on its current desired config (skipped in maintenance). **One-off** starts a chosen library file on a node that is in maintenance and idle without saving it anywhere (lifting maintenance later reverts it).
- **Updatable config** — edit individual updatable blocks. Changes are pushed to kotekan's updatable endpoints without a restart.
- **Log** — the last lines of kotekan's own log on the node, newest last (`GET /logs`: the 1000 lines kotekan keeps in memory when its config sets `log_buffer: true`, as the site's `chord/common.j2` does), read every 10 s; 50 to 1000 lines, warnings amber and errors red. The view follows the newest line until you scroll up. It is a read, so it works in every mode. A build from before the endpoint, or a config without the buffer, says so.

### Config library (`/configs`)

Every config file under the configs directory, with the nodes that render or include each (**Edit configs** on the dashboard). A node renders the file `nodes.yaml` names for it — typically one shared file per group, such as `chord/pathfinder.j2` — or its own `<group>/<node>.yaml|.j2` when it names none, and a file may `{% include %}` others, resolved from its own directory first and the configs root second, exactly as kotekan's loader does. Saving a file re-renders every node that uses it (a change that would not render on one of them is refused) and, outside maintenance, restarts them onto the new config. Local edits to the files are picked up too.

**Pull chord from GitHub** (page head) mirrors kotekan's `config/chord/` (config.yaml's `upstream:`) into `chord/` as one set: changed files are rewritten, new ones added and ones removed upstream deleted — unless a node still uses one, which is kept and reported — after every node that renders or includes any of them has been rendered with the whole set; a refusal writes nothing. The nodes it re-renders are put in maintenance first, so nothing restarts until you lift it. `choco config pull -n` shows what a pull would change.

### Node Pipeline (`/pipeline/<group>/<node>`)

Click **Pipeline** on a node (or **Live pipeline** from its node page) for the live view — everything here is a kotekan read, so it works in maintenance mode too.

A standalone full-viewport page: slim header with CHOCO/edit links instead of the usual chrome, dark by default with a theme toggle — one choice shared with every other page, which also has the toggle in its nav and defaults to light until you pick. The graph fills the screen — drag to pan, scroll to zoom around the cursor (trackpad pinch works too; shift+scroll stays a plain scroll), Fit/1:1 buttons, and a layout selector (curves (default) / ortho / polyline edge routing, an allowlisted `?layout=` preset that sticks in the URL, since crossing-heavy graphs read differently in each style). Zoom survives a refresh or a layout change.

The graph is a snapshot at fetch time, drawn from the running pipeline: each buffer's array layout and fullness (`3/24 (12.5%)` = full frames / total frames — a high fraction means the consumer is falling behind), measured frame and byte rates, per-stage CPU and GPU kernel times, with a red outline on a buffer that has no free frame left and a dashed one on a buffer nothing has ever flowed through. Stages sit in the config section they were declared in; GPU stages instead group by the card they drive, one region per `gpu_id`. The whole thing is recolored for dark mode via CSS on the inline SVG — fills go dark, outlines brighten, each node type keeping its hue, so blue buffers, amber CPU stages, orange GPU regions, violet I/O, magenta device memory and teal endpoints stay apart in either theme.

Buffers with `peek_hold` carry a persistent amber outline marking them clickable — click one (or tab to it and press Enter) and its live plot opens as a popup overlay in the corner, keeping the graph in view; the overlay's metadata button shows that frame's descriptor and metadata JSON. If the buffer list can't be read the page says so, rather than quietly showing a graph with nothing amber in it. The SVG is inlined after a whitelist-reconstruction sanitizer, so kotekan-supplied content can't run script.

### Edit Nodes (registry)

The **Edit nodes** button on the dashboard opens `/nodes/edit`, a drag-and-drop editor for `nodes.yaml`. Each node has a name, a host, a port, the library file it renders and a **dev** box (`development: true`: the node rests in development, see the mode control). Saving rewrites the YAML, rebuilds the in-memory registry from scratch (dropping queued changes), then automatically puts **every** node into maintenance mode and re-runs state discovery so each node's started/idle flag is set from the live kotekan runtime rather than a cold default. Lift maintenance individually or via the cluster-wide control once you've reviewed the new layout. Config files on disk are *not* moved when nodes change groups — that's an operator task.

### JSON API

Config changes can also be submitted programmatically:

- `POST /update/<group>` — queue a change for all nodes in a group
- `POST /update/<group>/<node>` — queue a change for a single node

Both accept JSON with:
- `{"action": "base_config", "config_content": "..."}`
- `{"action": "updatable_config", "endpoint": "...", "values": {...}}`
- `{"action": "set_started", "started": true}` — set the started/stopped state
- `{"action": "set_mode", "mode": "normal" | "maintenance" | "development"}` — set the node(s)' mode; development to normal is refused (409, `refused` names the nodes) and nothing changes
- `{"action": "set_maintenance", "maintenance": true}` — put the node(s) into maintenance; `false` lifts it, each node to its resting mode

Read-only status endpoints:
- `GET /api/status` — simple overall health: choco itself (`up`, `started_at`), each service's health string (`fpga`, `pdb`, `data`, `eop`, `bffs`, `calibration`, `waterfall`, `mapmaker`), and node counts by status (plus `total`, `started_desired`, `maintenance`)
- `GET /api/nodes/status` — per-node runtime status plus an aggregate summary
- `GET /api/nodes` — the node registry (groups/hosts/ports) as JSON
- `GET /api/config/<group>` — a sample node's desired kotekan config for the group (jobs use this to learn the `dish_inputs` element layout)
- `GET /api/pdb/map` — the master dish-input ↔ power-channel table plus its cross-check against kotekan's `dish_inputs` (bffs's `power` source reads it from here)
- `GET /api/files` — the `/files` scan as JSON (`?refresh=1` bypasses the cache): per root, each directory's count, size, span and `h5`, every counted file's `[bytes, mtime]` by name; the merged baseband dumps under `baseband`, the triggered dumps under `baseband_raw` and those of the beams under `baseband_beams`, the assembled dumps under `baseband_dumps` (`files`, `bytes`, `h5`), the calibrated nights' gain files under `calibration`
- `GET /api/transits` — the transit forecast as fetched (`forecast`, schema `chord-gnss-transit-windows/0`), what choco reads from it now (`summary`: whether the sky is quiet, the next transit, the quiet windows of at least `gnss.min_quiet_s` still ahead, every pass with its times) and the monitor's health; for anything that times a gain measurement
- `GET /metrics` — the same overall health in Prometheus exposition format (see below)
- `POST /trigger/baseband` — a baseband dump trigger from an outside telescope, relayed by the site proxy. The body is kotekan's `/baseband` request, with `beamformed` and `beams` if the sender wants a dump of the formed beams. choco checks it against the limits in `baseband_trigger`, sets `file_path`, and sends it to the running nodes. An `event_id` is sent one time only (a repeat gets 409). choco limits the data it sends for: it sizes each dump from kotekan's frame geometry and the request's DM error. A trigger gets 429, with `Retry-After`, if it is a dump of the beams that would leave more than `max_backlog_gb` not yet written at `write_mb_s`, a dump of the inputs while the last one is still read out (`sweep_s_per_dm` for each unit of its DM) or written (`raw_write_mb_s`), or past `max_gb_per_day` in the last 24 h. A dump of the beams also gets 429 if the target of one of its beams had `max_beam_dumps` dumps (100) in the last 12 h, i.e. in this transit. The two kinds do not wait for each other. Only the proxy can call it (see `config.yaml.template`).

One-off configs go the same way: `POST /oneshot/<group>` or `POST /oneshot/<group>/<node>` with `{"config_content": "..."}` starts the supplied config on nodes that are in maintenance and idle, recording nothing (200 with `started`/`skipped` per node, 409 if nothing started, 400 if the text does not render).

The config library is `GET /api/configs`, `GET`/`PUT /api/configs/<path>` and `POST /api/configs/pull` (the GitHub mirror; `{"dry_run": true}` only reports the plan) — `choco config ls|get|put|pull|use`.

The `/update/*`, `/oneshot/*` and `/api/*` endpoints bypass auth when called from `localhost` (from anywhere else a write there needs a login, the CSRF token in `X-CSRF-Token`, and a JSON body), and the `choco` command wraps them — `choco/cli.py`, stdlib only, installed to `/usr/local/bin/choco` by `choco.sh install` (the daemon itself is `choco-server`):

```bash
choco status                        # overall health
choco nodes                         # per-node table (-j for the JSON)
choco get /api/config/cx            # any GET endpoint: /api/pdb/map, /api/files, /metrics, ...
choco stop cx recv/recv1            # desired state -> idle; targets are <group> or <group>/<node>
choco start cx/cx19
choco maint off cx                  # lift maintenance (on = pause); each node returns to its resting mode
choco mode development cx/cx19      # or normal, maintenance; development -> normal is refused
choco push cx/cx19 new.yaml         # queue a base config (- reads stdin)
choco set cx updatable_config/bad_inputs '{"bad_inputs": [3, 7]}'   # or @values.json, or -
choco oneshot cx/cx19 once.yaml     # start an unrecorded config on a paused, idle node
choco config pull -n                # what a pull of kotekan's config/chord would change (drop -n to do it)
choco help [command]                # usage (bare `choco` prints it too)
```

Every reply is printed as JSON. Exit status: 0 ok, 1 rejected (the server's error on stderr) or misused, 2 choco unreachable. `--url` or `CHOCO_URL` point it elsewhere (a `./choco.sh develop` instance prints the line to use). By hand it is plain `curl -ks` against `https://localhost:5000` with a JSON body, e.g. `-d '{"action":"set_started","started":false}'`.

### Prometheus metrics

`GET /metrics` serves Prometheus exposition text and is **unauthenticated** (Prometheus
scrapes from another host and speaks neither login sessions nor CSRF tokens); it is
the only unauthenticated route besides the login pointer. It deliberately exposes only aggregate health and the jobs' own numbers — no node names,
hosts, or configs. In production, chord-sysops' `grafana_stack` scrapes it (job `choco`)
and provisions the **CHOCO** Grafana dashboard and the `Choco*` alerts from it.

- `choco_up` — 1 while choco is serving requests (Prometheus's own `up` metric
  covers total outage)
- `choco_start_time_seconds` — process start time; an increase means choco
  restarted.  The nodes keep their modes, except a node choco then puts in
  maintenance rather than restart (see the mode control)
- `choco_node_state_unsaved` — 1 while choco cannot write the file that keeps
  the node modes across a restart.  A restart of choco then puts every node
  in maintenance; if choco could not remove the older file either (its log
  says so), a restart restores the modes that file holds
- `choco_service_state{service,state}` — one-hot health per service (`fpga`:
  ok / no_timing / down / unconfigured / unknown; `pdb`: ok / no_states / down /
  unconfigured / unknown; `data` and `instrument`: ok / degraded / down / unconfigured / unknown;
  `archive`: ok / down / unconfigured / unknown;
  `gnss`: ok / stale / degraded / down / unconfigured / unknown;
  `eop`, `bffs`, `calibration`, `waterfall`, `pointing`, `mapmaker`, `acqnotes`, `tracking`, `orbits`, `eventmap`, `dumpplot`, `dumpfile`: ok / degraded / stale /
  failed / never_run / unknown — degraded = the job exited 2, meaning a
  dependency or input problem rather than a broken job)
- `choco_monitor_last_polled_timestamp_seconds{monitor}`, `choco_monitor_last_seen_timestamp_seconds{monitor}`
  — when each monitor last probed its service and last got a good answer; plus
  `choco_pdb_channels`, `choco_pdb_channels_on`, `choco_data_roots`, `choco_data_roots_ok`,
  `choco_instrument_problems`, `choco_archive_acquisitions`, `choco_archive_listing_timestamp_seconds`
- `choco_nodes{status}`, `choco_nodes_total`, `choco_nodes_started_desired`,
  `choco_nodes_maintenance`, `choco_nodes_held` (nodes choco itself put in maintenance
  after its own restart, until their mode changes or the registry is rebuilt), `choco_nodes_development`,
  `choco_nodes_config_error`, `choco_nodes_error`,
  `choco_kotekan_versions` (distinct versions the nodes report), `choco_queued_changes`,
  `choco_workers{phase}`, `choco_workers_failing` — the cluster as the sync loop sees it
- `choco_baseband_triggers_total{result}` — the baseband dump triggers received since
  choco started: `forwarded`, or the reason choco refused one (`malformed`,
  `out_of_range`, `unknown_sender`, `outside_window`, `duplicate`, `too_soon`,
  `daily_limit`, `beam_limit`). Every
  result counts from zero; the metric is there only when `baseband_trigger` is configured
- `choco_job_running{job}`, `choco_job_state_timestamp_seconds{job}` (the state file's
  mtime), `choco_job_run_timestamp_seconds{job}` and `choco_job_run_seconds{job}` (from
  the run file), `choco_job_degraded_reasons{job}`
- each job's own numbers, read from its `run.json` / `state.json` (never bffs's
  state file, which is the whole flag history): `choco_bffs_bad_inputs`, `choco_bffs_inputs`,
  `choco_bffs_file_timestamp_seconds` (the newest N² file the last run read — whether
  data is still landing), `choco_bffs_source_measured{source}` / `_flagged{source}`;
  `choco_calibration_good_frac`, `_calibrated_inputs`, `_transit_timestamp_seconds`,
  `_solution_timestamp_seconds`, `_sent`, `_nightly_timestamp_seconds`; `choco_waterfall_backlog`,
  `_files_rendered`, `_errors`; `choco_mapmaker_backlog`, `_files_imaged`, `_files_uncalibrated`,
  `_errors`, `_gains_timestamp_seconds`, `_clean_timestamp_seconds`, `_clean_run_seconds`,
  `_clean_components`, `_clean_residual_sigma`; `choco_pointing_coelevation_deg`, `_outliers`,
  `_table_timestamp_seconds`; `choco_acqnotes_acquisitions`, `_backlog`, `_measured`, `_written`;
  `choco_eop_table_entries`, `choco_eop_table_end_timestamp_seconds`
- `process_cpu_seconds_total`, `process_resident_memory_bytes`, `process_open_fds` — the
  web process, as the Prometheus client libraries report it

A value the source does not have is left out, never reported as zero. Example
alerts: `choco_service_state{service="eop",state="ok"} != 1` for a day,
`choco_nodes{status="down"} > 0`, `choco_nodes_held > 0`, `choco_node_state_unsaved == 1`, or
`time() - choco_bffs_file_timestamp_seconds > 1800` (no new data for half an hour).

## How Sync Works

```
Producers (web UI, API, CLI, config-file scan)
    → Serialized submit (one lock — one submission at a time)
        → Node queues (FIFO, each Node holds its own)
            → One NodeWorker greenlet per node (drains the queue, syncs to kotekan)
```

**Serialized submit** — the orchestrator's `submit_node` / `submit_group` / `submit_all` methods share a single lock, so only one caller modifies the queues at a time (a registry rebuild pauses submissions by holding the same lock). Group and all submissions fan one change out to every matching node, and each submission wakes the node's worker so the change is picked up immediately.

**One worker per node** — each node has exactly one owner greenlet. It drains all pending items (writing base config or updatable values to disk), then syncs to the remote kotekan instance:
- **Base config changes** — kill kotekan, wait for idle, start with the new config via `POST /start`
- **Updatable-only changes** — POST new values directly to updatable endpoints (no restart)
- **Poll (no changes)** — compare desired config vs. running config; push if drift is detected

Each worker schedules its own drift check: every `sync.poll_interval` while the node answers, backing off towards `sync.max_retry_interval` while it is unreachable. How many nodes may *restart* at once is bounded by `sync.max_concurrent_pushes`; polling concurrency is not. Per-node worker state (phase, failures, next check) is visible in `/api/nodes/status` and in `choco nodes`.

**Config-file scan** — every `poll_interval` the orchestrator compares the mtime of every config file against the previous scan (a plain stat sweep — no inotify, works on NFS). Changed, created, or deleted files are handled by type:
- **YAML/J2 files** — reloads the affected node's config and queues a poll for it (``vars.yaml`` changes re-render all nodes; ``nodes.yaml`` changes rebuild the registry)
- **`.updatable/` JSON files** — reloads the affected node's updatable store and queues a poll

**Load errors are surfaced, not fatal.** If a base config or updatable JSON file fails to parse, the affected node loads with a ``load_error`` and the service still starts. The dashboard shows the specific error (including the file name), and the sync loop **refuses to push any config to that node** until the error clears — pushing an incomplete `desired_config` could silently regress kotekan's runtime state. Errors clear automatically when the file becomes parseable again (file watcher reload) or when a fresh config is submitted via the UI / API (`save_base` / `save_updatable`). Stopped nodes (`started: false`) are still killed normally — load errors don't override the user's intent to stop a node.

**Startup state discovery.** When choco starts, `Orchestrator.discover_node_states()` probes every node in parallel and sets each `node.started` from the actual runtime state (STARTED → `True`, IDLE → `False`, unreachable → `False`). This happens before the node workers start, so choco never "resets" a running node back to idle just because the local default was `False`. A node that returns to normal mode is the exception: it keeps the stored `started`, so a kotekan that had just exited is started again.

**Node modes.** Every node has a mode: `normal`, `maintenance` or `development`. In maintenance all REST calls that mutate the node — `Node.push_updatable`, `Node.start`, and `Node.kill` — are no-ops (they log and return `False`), and the sync loop short-circuits before reaching them. Drift is still observed and the dashboard reflects the node's actual state (its live `/config` is read every 30 s for the updatable panel), but choco never writes to a paused node, even to enforce `started=False`. In development `start` and `kill` are the no-ops: the node runs its own config, and the sync loop reads `/config` every poll and pushes only the stored updatable values whose endpoint that config has, with the stored value's fields fitting the running block (kotekan refuses any other update). The mode and the started flag are kept in `/var/lib/choco/server/node_state.json` and restored when choco starts (a node the file does not know, or that `nodes.yaml` has since given another host, port or config file, starts in maintenance, with its started flag discovered from kotekan). If choco cannot write the file, it removes or empties it, so that a restart pauses every node, and it tries again every poll; lifting maintenance returns each node to its resting mode — development where `nodes.yaml` says `development: true`, else normal. Development leaves only into maintenance.

## EOP Broadcast

A companion oneshot service generates an Earth Orientation Parameter (EOP) table from IERS data and pushes it to every group as `updatable_config` under the `earth_rotation_data` endpoint.

**Schedule** — `choco-eop-broadcast.service` runs once on `choco.service` startup (`After=choco.service`, `WantedBy=choco.service`) and again daily at 12:00 UTC via `choco-eop-broadcast.timer` (`Persistent=true`, so a missed firing catches up on boot). One-off runs: `sudo systemctl start --no-block choco-eop-broadcast.service` (use `--no-block`: the unit retries forever on failure — deliberately, so it self-recovers when the FPGA master comes back — and a plain `start` would wait through those retries indefinitely).

**Config** — `/etc/choco/eop.yaml`, seeded from `jobs/eop/eop.example.yaml` (choco's loopback URL, the fpga_master address, `intervals_before`/`intervals_after`, the endpoint).

**Pipeline** (`jobs/eop/eop_update.py`):
1. Read `frame0_ns` from `fpga_master` over TCP.
2. Build a fresh EOP table on the UTC-midnight grid using `astropy` + IERS auto-download, covering `(now − intervals_before, now + intervals_after)` days.
3. If the state file (`state.json` in the job's state directory, `/var/lib/choco/eop`) exists, merge with stored state (policy below).
4. Wait for choco's web port, then `POST /update/<group>` for every group in `nodes.yaml`.
5. If *all* groups succeed, write the merged table back to the state file. On any failure, it is left alone so the next run merges from a known-good baseline.

**Merge policy** — stored entries are never overwritten, fresh entries are only ever appended after the latest stored one, and old entries are truncated only when the surviving table still brackets "now". The full policy and its reasoning are in [docs/design/jobs.md](docs/design/jobs.md).

## Bad-feed flag broadcast (bffs)

A companion oneshot service runs [bffs](jobs/bffs/) — the feed-flagging script
that lives in this repo's `jobs/bffs/` directory — every 30 seconds via
`choco-bffs-flag.timer`. bffs reads the newest kotekan N² output file, decides
which feeds are bad, and (only when the list changes) POSTs
`{"action": "updatable_config", "endpoint": "updatable_config/bad_inputs",
"values": {update_id, start_time, bad_inputs}}` to `POST /update/<group>` on
localhost. choco then relays the values to every kotekan node in the group at
`POST /updatable_config/bad_inputs`, where the `bufferBadInputs` stage turns
them into the RFI-kernel feed mask.

bffs runs from the choco venv (`jobs/run-job.sh bffs/bffs.py` finds `/opt/choco`
or the local checkout) with its config at `/etc/choco/bffs.yaml`, seeded from
`jobs/bffs/bffs.example.yaml` on first install — see
[jobs/bffs/README.md](jobs/bffs/README.md)
for the config format and flagging sources. The service runs once on choco
startup and on every timer tick; bffs records its state only after a
successful POST, so a run that fails while choco is still coming up is retried
on the next tick. Note that nodes sitting in **maintenance mode** receive no
pushes — choco stores the flags and reconciles them once maintenance is
lifted. A node in **development** receives them like a normal node, as
long as its own config has the `bad_inputs` endpoint with the same fields.

```bash
sudo systemctl status choco-bffs-flag.timer   # cadence
sudo journalctl -u choco-bffs-flag -f          # per-run logs
```

The header's **BFFS** badge tracks this job; its `bffs:` block in choco's
`config.yaml` names the unit; the job's files are read from `<state_dir>/bffs/`.

bffs reads two tables from choco rather than keeping its own copies: the feed
labels its flags are indexed against come from a group's kotekan `dish_inputs`
via `GET /api/config/<group>`, and the `power` source's channel→feed wiring
comes from the master PDB map via `GET /api/pdb/map`. Each run logs choco's
cross-check of that map against kotekan — a disagreement is a warning, not a
failure, since a label off the current element axis projects onto nothing (a
stale row leaves a feed unwatched; it cannot mis-flag one).

## Nightly gain calibration (calibration)

The gains come from chord_pipeline, which runs each night on the calibration
host: an RFI mask, gains from the calibrator transit (Tau A) and a ring map.
[jobs/calibration](jobs/calibration/) has the two halves of that:

- `nightly.py` is the driver on the calibration host. It runs the pipeline in
  frequency blocks and writes the night's products to the data disk. Its venv
  and its unit are not choco's: chord-sysops installs them.
- `calibration.py` is the choco job. `choco-calibration.timer` runs it every
  10 minutes. It takes the newest night's gains, makes sure the F-engine was
  not started again after the transit, and POSTs them to
  `POST /update/<group>` for relay to kotekan (`updatable_config/gains`).

The job sends a night's gains one time. It does not send gains from before
a start of the F-engine, or gains made with other digital gains than the
F-engine has now; the page gives the reason. A restart of kotekan starts a
new acquisition but does not stop the gains. Exit code 0 is success or
nothing to do, 2 is a dependency that was not available, 1 is an error.
The config is `/etc/choco/calibration.yaml` for both halves. See
[jobs/calibration/README.md](jobs/calibration/README.md).

```bash
sudo systemctl status choco-calibration.timer   # cadence
sudo journalctl -u choco-calibration -f          # per-run logs
```

## Visibility waterfalls and the data-file page

`/files` lists every acquisition under the configured data roots with its file count, size and newest mtime, and a **Waterfalls** column linking to a per-acquisition contact sheet. For the root the archive mirrors (`vis_files.archive`), an **Archive** column says how many of the directory's files Fir holds at the same size and mtime (all, k of N, none), from the transfer host's per-file listing, which choco polls every `interval` seconds (default 10 min) and shows as it stands with its age; nothing is asked of Fir when the page opens. An acquisition that Fir holds and the site no longer does is listed too, with its count and span there, in a section under the table that is closed until you open it (*N on Fir only*). A directory whose data files were deleted on site while its notes stay is listed there the same way, and its notes still open. The merged baseband dumps (`vis_files.baseband`, the `<trigger>_merged` directories) end the table the same way, with an **Info** popover that reads a dump's first part file (start, length, band, elements, sample type, sources, digital gains) and the stamped lines of its merge log. The triggered dumps are lines, not tables; the Triggered dumps page has each event. One line gives the number of [assembled HDF5 files](#dump-files) (`vis_files.baseband_dumps`) and how many of them Fir holds at the same size and mtime. The raw dumps (`vis_files.baseband_raw`) and those of the beams (`vis_files.baseband_beams`) have a line each with their number and size. The sheet starts with the **array coherence**: one waterfall of the median, over all feeds, of each feed's coherence with the array. Under it, the **visibility triangles**: every pair's coherence averaged over the band, below the diagonal over the whole acquisition and above it in the latest file only (X × X, Y × Y and X × Y; a dead feed is a dark row and column, a feed that changed is a row that differs on the two sides); hover names the pair and the half, a click opens the pair's waterfall. Below it, each feed's coherence or its autocorrelation (a tab for each; the browser remembers the choice) is laid out as the dishes stand (rows A–H, columns 01–08, X left of Y). Then come the autocorrelation level of each feed in the last file, relative to the median of its polarization, and the **X-engine streams**: per stream its node, the node's build, the channels it did not deliver, and the bins in which it masked a different number of feeds than most streams (a late or missed flag update). Click a waterfall to open it with axes. Columns beside it show, row for row, the feed's mask (on all streams or only on some), whether the RFI mask was off, and the share of channels lost. There are no band selectors: the band is always whole. The images are rendered by the [waterfall job](jobs/waterfall/) (`choco-waterfall.timer`, every 2 minutes): one append-only PNG per correlation product, grown as kotekan's files land, never recomputed. The F-engine's digital gains are divided out, so the waterfalls and the autocorrelation levels show the power at the ADCs (acquisitions started before the job had this keep them in). The job removes old images (never the data): the cross products' after `keep_cross_days`, all of an acquisition's after `keep_days`. Its config is `/etc/choco/waterfall.yaml`; choco finds the image tree from the `waterfalls_dir` the job records in its `state.json`. See [jobs/waterfall/README.md](jobs/waterfall/README.md).

## Sky map

The [mapmaker job](jobs/mapmaker/) (`choco-mapmaker.timer`, every 2 minutes) folds each new N² file into two drift-scan maps on a sidereal grid, 4096 bins of RA by a strip of Dec around the pointing, in log-spaced colour bins that cover the whole clean spectrum and are painted as hues from red (300 MHz) to violet (1500 MHz): a **sky map** of every pass (Sun excluded), shown on the MAP page deconvolved and in context on the 408 MHz sky, and a **daily map** of the last sidereal day. It calibrates itself on the brightest source transiting the beam (Cyg A for the current pointing), so the maps are in units of that source's flux and colour is spectral index relative to it (white = Cyg A's spectrum); the stretch is arcsinh in those units by default. With two rows of dishes the Dec axis carries grating lobes per bin, tapered by the beam, that localise only in the sum over the spectrum; a second unit (`choco-mapmaker-clean.timer`, every 15 minutes) deconvolves the sky map with a joint-bin CLEAN against the dirty beam the map was made with and restores the components with one beam for every bin. The `/service/mapmaker` page shows the deconvolved map, both dirty images and the calibration, coverage, backlog and CLEAN facts, and the pointing that kotekan reports next to the configured pointing (in warning colour when they differ by more than one Dec row); its config is `/etc/choco/mapmaker.yaml`. See [jobs/mapmaker/README.md](jobs/mapmaker/README.md).

The current sky, with the beam, the Sun and the Moon, is on the Stellarium page (the menu's **Stellarium** link), which replaced the skymap job in 2026-11. `choco.sh install` removes what an earlier install left of that job (`RETIRED_JOBS`).

## Dish pointing

The [pointing job](jobs/pointing/) (`choco-pointing.timer`, every 10 minutes) reads the site's antenna angle table (`http://px.chord-observatory.ca/chord-angle-csv`, one row per foundation; `Ant angle` is signed like kotekan's `dish_coelev_deg`, south of zenith negative) and keeps `dish_coelev_deg` in the config library's `vars.yaml` at the value the array dishes share. kotekan's `telescope.j2` renders that variable, so every node and the N² files follow the table; the skymap job reads the same value through `/api/config/<group>`.

**Rules** — the table is untrusted input. The fetch is bounded (`max_bytes`), the text must be ASCII, every field must match a fixed pattern, the signed angle must agree with the unsigned one and its side, and the 64 pathfinder foundations (A1–H8) must each appear once. The array value is the angle at least `min_agree` (56) of them share; dishes that differ are listed in `run.json` and not applied. Anything short of a valid table, or no angle with that many dishes (the dishes are moving), changes nothing and exits degraded: the last applied value stands until a valid table arrives. Nothing read from the table is written anywhere; `vars.yaml` gets a float, the history (`history.jsonl` in the job's state directory) floats and the labels that matched.

**A change** is written through `PUT /api/configs/vars.yaml` with `pause` (the `--pause` of `choco config put`): the nodes `vars.yaml` re-renders are put in maintenance first, as a pull does, so the new pointing restarts nothing until you lift it. The run logs the old and new value and the nodes it paused; `run.json` carries the same. `pause: false` in `/etc/choco/pointing.yaml` lets the sync loop restart them at once instead. A hand run: `jobs/run-job.sh pointing/pointing.py /etc/choco/pointing.yaml -n` (dry run: fetch and compare, write nothing). The POINTING page shows the last run and the latest table as the dishes stand, rows A–H of eight, each dish's angle on the array value's ground or, where it differs, the figure (`state.json`, rewritten when the table changes).

**Deploying the variable** — the job must have written `vars.yaml` once before a `telescope.j2` that renders `{{ dish_coelev_deg }}` is pulled: unset, the variable renders null and kotekan refuses to start. The first write changes no rendered config, so it restarts nothing; the pull then renders the same value and lifting maintenance restarts nothing either.

## Tracking beams

kotekan forms 16 tracking beams on the X-engines (`bb_enabled` in the library's `vars.yaml`; kotekan's `config/chord/bb.j2`). Each beam follows one point on the sky. The receiver node writes the power of the beams (`bb_power` files) and a record of where each beam pointed (`bb_pointing` files) below `/mnt/cs00/data/beams`: the beams on a target in `tracking/`, the beams with a fixed pointing in `fixed/`, and the pointing records of all beams in `pointing/`. Each has one `acq_<start time>` directory for each start of the receiver, with the same name in the three.

**The Tracking beams page** (`/beams`) keeps the list of targets. A target has a name, an ICRS (J2000) position and a window: the time before and after its transit during which a beam follows it (the default is ±10 minutes). Give the position in degrees, or in sexagesimal with the right ascension in hours. To change a target, save it again with the same name. A target can be disabled without deleting it. Only a user in a write group can edit the list.

The dishes do not move, so a target transits once each sidereal day, 3 min 56 s earlier each day. The page lists the targets in the order of their next transit and draws the windows of the next 24 hours, with the number of beams in use.

**A fixed pointing** is a direction of the telescope and not a point on the sky: an hour angle and a declination, in degrees. The beam stays there and the sky drifts through it; with the hour angle 0, a source at that declination crosses the beam when it transits. A row of fixed pointings along the meridian is a fence that shows what passes overhead. Add one with the second form of the page. A fixed pointing holds a beam all the time, so each one leaves one beam less for the targets. It must be at least 5° above the horizon.

**Each row has its output.** The cadence is the time between two output samples: kotekan's time bins of 1.31 ms, summed (the default is 1 bin for a target and 32 bins, 41.9 ms, for a fixed pointing). The truncation is the largest rounding error of a written value, as a fraction of its noise (the default is 0.1; 0 keeps every bit). A row that is set to "not written" keeps its beam, but the receiver node writes nothing for it. The page shows the estimated size on disk for each row, per minute, and the total for the beams that are written now. The sizes are estimates until files are measured.

**At most 16 windows can be open together**, because there are 16 beams. A fixed pointing counts as a window that is always open. The page refuses an edit that needs more and names the targets that would be open together. The windows do not move against each other from day to day, so a list that the page accepts is correct for every day.

**The [tracking job](jobs/tracking/)** (`choco-tracking.timer`, every minute) reads the list and does the work:

- It gives each target a beam while its window is open. A target keeps its beam for the whole window. A window that opens takes the lowest free beam, so the beam of a target can change from one day to the next.
- It switches a beam on up to one minute before its window starts, and off at the end of the window. A beam that is off has zero power.
- It converts the position to the apparent (CIRS) position of date, which is what kotekan takes, when the window opens.
- It gives each fixed pointing a beam all the time, and sends kotekan its azimuth and elevation.
- It sends kotekan the output of each beam: if the beam is written, the cadence, and the truncation. A beam is written only while it has a target or a fixed pointing. Thus the receiver node writes nothing for a target between its windows. A fixed pointing is written all the time, unless its row is set to "not written".
- kotekan has two lists of outputs, and the receiver node writes each to its own directory. The job puts a beam on a target in the first list (`tracking/`) and a beam with a fixed pointing in the second list (`fixed/`). Thus the files of the fixed pointings can be kept or deleted apart from the files of the windows.
- It sends fixed pointings only if `fixed_pointings: true` is in `/etc/choco/tracking.yaml`. kotekan stops on a list of beams that it cannot read, and only a build with fixed pointings in `setBBBeams` can read them. Set the key when every X-engine runs such a build. Without it, the job leaves the fixed pointings off and reports it (yellow tag).
- It sends to kotekan only when something changes, through choco (the `cx` group; endpoints `updatable_config/bb_tracking_beams`, `updatable_config/bb_beam_outputs` and, with the fixed pointings, `updatable_config/bb_fixed_outputs`). choco stores the values and sends them again to a node that restarts. A node whose config has no beams ignores them.

The job's files are in `/var/lib/choco/tracking`: `targets.yaml` (the list; the page writes it), `state.json` (the beams that are on now), `history.jsonl` (one line for each change: the target of each beam and the time) and `run.json`. To find which target a beam followed at a given time, read `history.jsonl`, or compare the `bb_pointing` record with the CIRS positions.

If `targets.yaml` is edited by hand and has an error, the job fails (red tag) and changes nothing: the beams stay as they were. If a list edited by hand needs more than 16 beams, the job leaves the windows that open last without a beam and reports it (yellow tag).

## Event map

The [eventmap job](jobs/eventmap/) (`choco-eventmap.timer`, twice a day at 00:30 and 12:30 UTC) draws the map of the incoherent search's events on the Incoherent beam page. It reads the lines that the search added to its `candidate_file` (`/etc/choco/eventmap.yaml`) since the last run. It keeps each event in compact form, one file for each UTC day (about 1 MB a day), and draws every day that it keeps as one map: local sidereal time across, DM up. A source transits at the same sidereal time every day, so its events add up from day to day. A cell is the sum of the S/N of its events, divided by the number of days with data at that sidereal time. Events flagged `undispersed` are left out. The job draws the map twice: small for the page, beside the event list, and full size (2550 × 1125 px) with the catalogue pulsars named, which a click on the small map opens.

The job keeps its read position as a byte offset. If the candidate file is replaced or becomes shorter, the job reads it again from the start; an event that it already keeps is not counted again. It sends nothing to choco or kotekan.

The job's files are in `/var/lib/choco/eventmap`: `events/<YYYY-MM-DD>.npy`, `eventmap.png`, `eventmap-small.png`, `state.json` (the read position and what the map holds) and `run.json`. The tag of the Incoherent beam item is this job's health; it is `stale` when the map is more than a day old.

## Dump plots

The [dumpplot job](jobs/dumpplot/) (`choco-dumpplot.timer`, every 5 minutes after the last run ends) draws each triggered baseband dump for the Triggered dumps page. It asks choco for the forwarded triggers (`/api/triggers`, loopback) and looks at the directory of each dump that it has not plotted, `baseband_raw_<event_id>` under `dump_root` (`/etc/choco/dumpplot.yaml`). When no file of the dump has changed for `settle_s` (300 s), the job reads every file and draws the dump: the mean power of the inputs for each channel in samples of 41 µs (below 300 MHz, of the inputs of rows G and H only: the other rows have no sky signal there), each channel shifted by the DM delay to 400 MHz, so the window that the trigger asked for lines up at every frequency. kotekan widens the window by the delay of the DM error, so the data at low frequencies is wider: the plot has the shape of an hourglass. On top is the band sum of the clean channels; at the side is the noise of each row against the radiometer level. Nothing is masked. A dump of the beams (a trigger with `beamformed`) is under `beam_root`; the job reads it with `choco.beamdump` and draws each beam the same way, from the power of its two polarizations, one plot for each beam.

The job plots one dump in each run. A dump is 16–24 GB, so a run that plots one takes 10–15 minutes with `procs` (2) processes. A dump with fewer files than the nodes named is plotted with the files that arrived, and the title says so. A trigger whose files do not arrive in `give_up_s` (one hour) is recorded as `no files`. A dump that cannot be read or drawn is recorded as `failed` (yellow tag) and is not tried again; to try again, delete its entry from `state.json`.

The job's files are in `/var/lib/choco/dumpplot`: `<event_id>.png`, `state.json` (for each event: the outcome, the files, the band sum's highest point and when) and `run.json`. When a new version of choco changes the plot, the job draws the dumps that are still on disk again, after the new ones.

**The digital gains of a beam dump.** A second unit (`choco-dumpgains.timer`, every 5 minutes) copies the F-engine's digital gain file into the directory of each beam dump as `digital_gains.h5`. It is the newest gain set under `gain_root` that is older than the dump, which is the set that the F-engine had loaded. `update_id` in the file names the set. The unit never replaces a copy. If a beam dump has no gains one hour after its trigger, the dumpplot job is `degraded` and names the dump. To see which set each dump would get: `jobs/run-job.sh dumpplot/dumpgains.py /etc/choco/dumpplot.yaml -n -v`. A raw dump gets its gains in its HDF5 file (see Dump files).

## Dump files

The [dumpfile job](jobs/dumpfile/) (`choco-dumpfile.timer`, every 5 minutes) puts each raw triggered dump (7424 files, 23 GB) into one HDF5 file, `baseband_<event_id>.h5` in `out_root` (`/mnt/cs00/data/baseband_dumps`). The file transfer to Fir sends these files and not the raw ones.

The job assembles a dump as soon as all of these are true:

- Each node that choco asked named its files, and each file has the size that the node promised.
- No file changed for `settle_s` (10 minutes), and no file has a lock file.
- The dump plot is made.
- The night of the transit nearest to the dump is calibrated, or the calibration skipped it. The job waits at most `calibration_wait_s` (16 hours) after that transit. A dump taken at the transit waits about 8 hours.

A dump that is not complete after `give_up_s` (6 hours) is assembled with what arrived. The samples that did not arrive are 0, `samples_present` counts those that did, and the attribute `missing` and the Triggered dumps page say what is missing. The frequencies of a node that did not answer the trigger are not in the file. While it reads, the job compares the header of every frame with the promise. Then it reads the new file back and compares every sample and the gains with the raw files. Only then does the file get its name. A difference is `failed`, and no file stays. To try a dump again, delete its entry from `/var/lib/choco/dumpfile/state.json`. To see what each dump lacks: `jobs/run-job.sh dumpfile/dumpfile.py /etc/choco/dumpfile.yaml -n`.

**The file.** `baseband` is `uint8 [freq, time, input]`, compressed with zstd, one chunk for each frequency. To read it with h5py, `import hdf5plugin` first. Several processes can read one file at the same time.

| | |
|---|---|
| a sample | real = `(byte >> 4) - 8`, imaginary = `(byte & 15) - 8`; a byte 0 is no data |
| `start_fpga[freq]` | the FPGA count of time index 0. The time axis is dedispersed: each frequency is shifted by the delay of the trigger's DM, in whole samples |
| `first_sample[freq]`, `num_samples[freq]` | where the data is on the time axis; the row is 0 outside |
| `samples_present[freq]` | how many of these samples arrived; the others are 0 |
| unix time, ns | `fpga0_unix_ns + sample_ns * (start_fpga[freq] + time)` (attributes of the file) |
| `index_map/` | `freq` and `freq_id`; for the inputs `label` (`A01X`), `pol`, the place in the grid and the feed position, from the N² file of the time (`inputs_from`) |
| `digital_gains/` | the F-engine's gains that are in the samples, with their own input order. `digital_gains_from` names the source |
| `calibration_gains/` | `gain` and `weight` `[freq, input]`: calibrated voltage = `gain` × sample. A gain of 0 is no solution. The attributes `night`, `transit_time` and `hours_from_dump` say which night |
| `telescope` | the geometry and the pointing, as attributes |

**The calibration gains of a dump** are those of the nearest transit that is valid for it. A start of the F-engine moves the delays, so a night is valid only if its F-engine start, its digital gains and its input labels are those of the dump. If no night is valid (for example, after a start of the F-engine and before the next good transit), `calibration_gains` has no datasets, `night` is empty, and `nights_not_valid` gives the reasons. kotekan keeps the gains that it last got, also after a start of the F-engine. `used_by_kotekan` names the night whose gains the live beams used at the time of the dump; this can be a different night.

To give gains to the files that have none (files made before 2026-12-17, or a night that was solved late), run the job as `choco` with `--add-gains`: `jobs/run-job.sh dumpfile/dumpfile.py /etc/choco/dumpfile.yaml --add-gains`. It copies each file, adds the gains, compares all the samples with the original, and then replaces the file.

**A dump that fails.** A dump whose data is wrong fails at once. For any other error the job tries the dump three times, after the dumps that it tried less often. The job stays degraded while a failed dump has its raw files, because nothing deletes them. To assemble the dump again, run the job as `choco` with `--retry <event_id>`; to accept the failure, delete the raw directory.

**The raw files are deleted** by a second unit, `choco-dumpclean.timer` (every hour). It deletes `baseband_raw_<event_id>` only if the job assembled and verified the dump, the HDF5 file still has its verified size, no raw file changed after the job began to assemble the dump, the dump is plotted (with the present version of the plot), and Fir holds the file with the same size and modification time. If one of these is not true, or if Fir does not answer, the raw files stay. A dump without an HDF5 file is never deleted. To see what would be deleted: `jobs/run-job.sh dumpfile/dumpclean.py /etc/choco/dumpfile.yaml -n -v`.

## Satellite orbits

The [orbits job](jobs/orbits/) (`choco-orbits.timer`, once a day) fetches the current orbit elements of the catalogued objects and keeps every fetch. The sources publish only the newest element set of each object. To find where a satellite was during an observation, you need the set that was current at that time, so the job keeps them all. It sends nothing to choco or kotekan.

**The sources** are in `/etc/choco/orbits.yaml`:

- `active`: every operating satellite, from CelesTrak.
- `starlink-supgp`: the Starlink satellites again, from CelesTrak's supplemental data. These sets are fitted to SpaceX's own ephemerides. They are more accurate and they follow planned manoeuvres.
- `all-satchecker`: every object in orbit, with dead satellites, rocket bodies and debris, from the IAU CPS SatChecker service. This source updates once a day.

**The archive** is `orbits_dir` (`/mnt/cs00/data/orbits`). Each fetch is one file, `<source>/<year>/<source>_<fetch time>.csv.gz`: the CCSDS OMM columns as CSV, as the source sent them. The archive grows by 3 files and about 3 MB a day. With `keep_days` set (90), each run removes the files that were fetched more than that many days ago; the newest file of a source always stays. Remove the key to keep everything. `jobs/orbits/orbit_archive.py` reads the archive: `elements_at(root, source, t)` gives, for each object, the element set with the epoch nearest the unix time `t`. The module needs only the standard library.

**The sources limit their clients.** CelesTrak refreshes its data every 2 hours. It answers 403 to a second download of data that has not changed, and it blocks an address that collects errors. Thus the job obeys these rules:

- It asks a source at most once in `min_interval_h` (7 hours), also after an attempt that failed.
- It does not retry, and it does not follow a redirect.
- A source that fails makes the run degraded (yellow tag). The next timer run is the retry.

Do not add a CelesTrak group that another service on the site downloads. Do not start the job by hand in a loop.

**A reply is checked before it is kept.** It must be smaller than `max_bytes` and must be a table with the `NORAD_CAT_ID` and `EPOCH` columns and at least `min_objects` rows. A zip must hold one file. A reply that is the same as the last file of the source is not written again.

The job's files are in `/var/lib/choco/orbits`: `state.json` (for each source: the last attempt, the last success, the number of objects, the last file and the last error) and `run.json`. A hand run that asks nothing: `jobs/run-job.sh orbits/orbits.py /etc/choco/orbits.yaml -n` names the sources that are due.

## Tests

```bash
./choco.sh test
```

This runs the main suite in `tests/` and then each job's own suite (`jobs/*/tests/`, each with its own `pytest.ini`). Arguments are forwarded to every invocation.

## Project Structure

```
choco/
├── app.py          # load_config, create_app, TLS, gevent server, `choco-server`
├── cli.py          # `choco`: stdlib client for the localhost JSON API
├── web.py          # Flask blueprint: all routes and partials
├── library.py      # the config library: entries, the save check (every user re-rendered), writes, the upstream pull
├── jobdetail.py    # what each job's page summarises from its files (JOB_DETAILS; no Flask)
├── state.py        # Node (config state, queue, kotekan REST client), Registry
├── sync.py         # ChangeItem, NodeWorker, Orchestrator
├── upstream.py     # GitHub mirror of kotekan's config/chord into the library (plan by blob sha, fetch, verify)
├── fpga.py         # FpgaMonitor (fpga_master poll + controls), GainArchive, FileArchive (h5read subprocess)
├── powerdb.py      # PdbMonitor: power_db poll and the one read-modify-write-verify behind every power control
├── pipeline_svg.py # dot layout presets, render_dot_svg, the SVG whitelist sanitizer
├── jobstatus.py    # job_status / timer_status / job_logs / read_state_json (systemd + state files)
├── manualflags.py  # the bffs manual override file, read and edited by one rule (shared with bffs)
├── monitor.py      # PolledMonitor / HttpMonitor: the menu's pollers' shared lifecycle
├── http.py         # fetch(): the one HTTP request helper (retries, OSError) for state, fpga, powerdb, upstream
├── hosttool.py     # run_tool(): systemctl / journalctl / dot, the one way
├── pdbmap.py       # Master dish-input <-> PDB channel CSV + kotekan cross-check + power_db wire conventions (stdlib; shared with bffs)
├── instrument.py   # The /instrument page: wiring.csv, boards from kotekan's config, InstrumentMonitor (Prometheus)
├── datafiles.py    # /files scan and the DATA badge probe (threadpooled NFS access)
├── beam.py         # /incoherent: the search's waterfall frame, its rows by number, the candidate file (no Flask)
├── tracking.py     # /beams and the tracking job: the targets file, transit windows, how many beams a list needs, which beam a target gets (stdlib + yaml)
├── waterfalls.py   # Read side of the waterfall image tree (hub-safe, cached)
├── h5read.py       # h5py subprocess for the gain archive (never imported for its deps)
├── dishlabels.py   # dish_inputs table (dish_table, DishType) + per-element label layout (stdlib; shared with the jobs)
├── acqtree.py      # the data trees and their names: acquisitions, vis files, waterfall shards (stdlib)
├── observatory.py  # the site and the bright sources, once (stdlib; jobs only)
├── healpix.py      # 408 MHz HEALPix map: FITS reader + RING lookup (numpy; jobs only, never the web)
├── n2file.py       # kotekan N² file axes: element labels, freq, prod (h5py; jobs only, never the web)
├── beamdump.py     # a triggered dump of kotekan's baseband beams read back: every beam of a frequency on one sample axis, from a file of one frequency or of many; `python -m choco.beamdump <dir>` lists a dump (numpy; jobs only, never the web)
├── jobclient.py    # loopback JSON client, state dirs, atomic writes, run plumbing (stdlib; jobs + CLI)
├── trigger.py      # baseband dump triggers relayed by the site proxy: the gate, the strict request check, the record (no Flask)
├── auth.py         # login sessions (signed cookie + in-memory users), proxy sign-in and roles, trusted hosts, localhost bypass decorator
├── templates/      # Jinja2; _*.html are htmx partials; pipeline/plot are standalone pages
└── static/         # pico.css, htmx, idiomorph, Sortable (vendored); bufferplot.js, pipeline.js
jobs/               # One dir per job: systemd units, code, tests; run-job.sh runs any of them
├── choco.service   # Main service (Type=notify)
├── eop/            # EOP table broadcast (on choco start + daily); eop_utils.py is vendored
├── bffs/           # Bad-feed flagging (30 s timer); sources/ = one module per signal
├── calibration/    # Nightly gain calibration: the pipeline driver for the calibration host, and the relay of its gains (10 min timer)
├── waterfall/      # Append-only visibility waterfall PNGs (2 min timer)
├── mapmaker/       # Drift-scan sky maps, frequency as hue, sky + last day (2 min timer); CLEAN of the sky map (15 min timer)
├── orbits/         # Satellite orbit elements into the orbit archive (daily timer); orbit_archive.py reads it
├── eventmap/       # The incoherent search's events stacked by sidereal time (twice a day)
├── dumpfile/       # One verified HDF5 file of each raw triggered dump, for the archive (5 min timer)
├── dumpplot/       # A dedispersed plot of each triggered baseband dump, and the F-engine gains beside it (5 min timers)
└── acqnotes/       # Per-acquisition README + acq_info.yaml written into subset/ (hourly); timeline.yaml is curated history
configs/            # nodes.yaml, vars.yaml, pdb_map.csv, the config library (<dir>/<file>.j2, legacy <group>/<node>.yaml|.j2)
tests/              # pytest; test_<module>.py per module, test_web_<area>.py for routes, test_route_auth.py sweeps every route's exposure
docs/design/        # Design rationale, one file per subsystem (listed at the end of CLAUDE.md)
```

`eop_utils.py` is vendored from [kotekan](https://github.com/kotekan/kotekan/) (`tools/earth_orientation/eop_utils.py`). It should not be modified in this repo.
