#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

INSTALL_DIR=/opt/choco
CONFIG_DIR=/etc/choco

# --- Helpers ---

# The destriped 408 MHz all-sky map (Haslam et al. 1982; Remazeilles et
# al. 2015), a 12.6 MB HEALPix FITS from NASA LAMBDA: the mapmaker's
# context image (it reads jobs/mapmaker/'s copy, through
# choco/healpix.py).  Fetched at install rather than committed; the hash
# pins the exact file the job was checked against.
SKY_MAP_URL=https://lambda.gsfc.nasa.gov/data/foregrounds/haslam_2014/haslam408_ds_Remazeilles2014.fits
SKY_MAP_SHA256=7e59071e2dad44c011703abc35ddcf16c4c50dac784c3d9d09829b84b7d8f2d1

# Jobs taken out of the repo.  Install copies jobs without deleting, so
# what an earlier install left of one (its units, code, state and config)
# would go on running, unseen by choco; retire_jobs removes it.
#   skymap: the current-sky strip plot, retired 2026-11 for the
#           observatory page on the site proxy.
#   eigencal: the point-source gain calibration, retired 2026-12 for the
#           calibration job (the nightly pipeline on the calibration host).
#           Its state is kept: the gain_*.h5 solutions in
#           /var/lib/choco/eigencal are results, not something to make again.
RETIRED_JOBS=(skymap eigencal)
RETIRED_KEEP_STATE=" eigencal "

retire_jobs() {
    local job unit
    for job in "${RETIRED_JOBS[@]}"; do
        for unit in "choco-$job.timer" "choco-$job.service"; do
            if [ -f "/etc/systemd/system/$unit" ]; then
                systemctl disable --now "$unit" 2>/dev/null || true
                rm -f "/etc/systemd/system/$unit"
                echo "Removed the retired job's $unit"
            fi
        done
        rm -rf "${INSTALL_DIR:?}/jobs/$job"
        case "$RETIRED_KEEP_STATE" in
            *" $job "*) ;;
            *) rm -rf "/var/lib/choco/$job" ;;
        esac
        rm -f "$CONFIG_DIR/$job.yaml"
    done
}

# fetch_sky_map DIR: put the map in DIR unless a verified copy is there.
# A failed download warns and leaves the mapmaker without its context
# image (it reports degraded) -- never fails the install.
fetch_sky_map() {
    local dir="$1" name="${SKY_MAP_URL##*/}"
    local dest="$dir/$name" tmp
    if [ -f "$dest" ] && echo "$SKY_MAP_SHA256  $dest" | sha256sum -c --status; then
        return 0
    fi
    tmp="$(mktemp "$dir/.$name.XXXXXX")"
    if curl -fsSL --retry 2 -o "$tmp" "$SKY_MAP_URL" \
            && echo "$SKY_MAP_SHA256  $tmp" | sha256sum -c --status; then
        chmod 644 "$tmp"
        mv -f "$tmp" "$dest"
        echo "Fetched the 408 MHz map ($name)"
    else
        rm -f "$tmp"
        echo "Warning: could not fetch a verified $name from $SKY_MAP_URL;"
        echo "  the mapmaker draws no context image until it is in $dir."
    fi
}

ensure_local_venv() {
    local venv="$SCRIPT_DIR/.venv"
    # Run as invoking user when under sudo so venv stays user-owned
    local as_user=""
    if [ -n "${SUDO_USER:-}" ]; then
        as_user="sudo -u $SUDO_USER"
    fi
    if [ ! -x "$venv/bin/choco-server" ] || ! $as_user "$venv/bin/python" -c "import choco" 2>/dev/null; then
        echo "Setting up local venv..."
        $as_user python3 -m venv --upgrade-deps "$venv"
        # Locked deps first so dev runs the same versions a deploy gets;
        # the editable install then only adds choco itself + dev tools.
        if [ -f "$SCRIPT_DIR/requirements.lock" ]; then
            $as_user "$venv/bin/pip" install --require-hashes -r "$SCRIPT_DIR/requirements.lock"
        fi
        $as_user "$venv/bin/pip" install -e "$SCRIPT_DIR[dev,jobs]"
    fi
}

ensure_iptables() {
    for pair in 443:5000 80:8080; do
        local from="${pair%%:*}" to="${pair##*:}"
        if ! iptables -t nat -C PREROUTING -p tcp --dport "$from" -j REDIRECT --to-port "$to" 2>/dev/null; then
            echo "Adding iptables redirect: $from -> $to"
            iptables -t nat -A PREROUTING -p tcp --dport "$from" -j REDIRECT --to-port "$to"
        fi
    done
}

check_ports() {
    local busy=()
    for port in "$@"; do
        if ss -tlnp 2>/dev/null | grep -q ":${port} "; then
            busy+=("$port")
        fi
    done
    if [ ${#busy[@]} -gt 0 ]; then
        echo "Error: port(s) ${busy[*]} already in use:"
        for port in "${busy[@]}"; do
            ss -tlnp 2>/dev/null | grep ":${port} " | sed 's/^/  /'
        done
        exit 1
    fi
}

check_config() {
    local config="$1"
    local warnings=()

    if grep -qE '^\s*secret_key:\s*(change-me|dev-key-change-me)?\s*(#.*)?$' "$config" 2>/dev/null; then
        warnings+=("server.secret_key is a placeholder -- choco refuses to start with it; set it to the output of: python3 -c 'import secrets; print(secrets.token_hex(32))'")
    fi
    # choco has no login of its own (2026-10): an ldap: block is refused.
    if grep -qE '^ldap:' "$config" 2>/dev/null; then
        warnings+=("the ldap: block is retired -- choco refuses to start with it; remove it (people sign in through the site proxy, server.proxy_auth)")
    fi

    if [ ${#warnings[@]} -gt 0 ]; then
        echo ""
        echo "Warning: $config needs attention:"
        for w in "${warnings[@]}"; do
            echo "  - $w"
        done
        echo "  Edit with: sudo \$EDITOR $config"
        echo ""
    fi
}

# The deployed wiring tables: the master PDB channel map (dish input <->
# power board/chip/channel) and the switch wiring (switch port <-> crate
# slot or node NIC port). They may be the only authoritative record of
# that wiring, so they are treated like config.yaml rather than like a
# kotekan config: seeded once, never replaced by an install, and if the
# repo copy differs it is staged alongside for the operator to merge.
WIRING_TABLES="pdb_map.csv wiring.csv"

copy_repo_configs() {
    # tar rather than cp -r so the tables can be excluded.  configs/.updatable
    # is runtime state and untracked, so a checkout has none to copy.
    local excludes=() name
    for name in $WIRING_TABLES; do excludes+=(--exclude="./$name"); done
    tar -C "$SCRIPT_DIR/configs" "${excludes[@]}" -cf - . \
        | tar -C "$CONFIG_DIR/configs" -xf -
}

deploy_wiring_tables() {
    local name src dest
    mkdir -p "$CONFIG_DIR/configs"
    for name in $WIRING_TABLES; do
        src="$SCRIPT_DIR/configs/$name"
        dest="$CONFIG_DIR/configs/$name"
        [ -f "$src" ] || continue
        if [ ! -f "$dest" ]; then
            cp "$src" "$dest"
            echo "Seeded $dest -- check it against the real wiring before use"
        elif cmp -s "$src" "$dest"; then
            rm -f "$dest.new"
        else
            cp "$src" "$dest.new"
            echo "Kept existing $dest (a wiring table, deployment data);"
            echo "  the repo copy is at $dest.new -- merge by hand if you want it."
        fi
    done
}

# --- Commands ---

cmd_install() {
    local overwrite_configs=""
    # Jobs another host runs (--without-job <job>, repeatable): their code
    # is installed, their units are not, and choco reads their run file.
    local without_jobs=" "
    # True for a unit file (jobs/<job>/choco-*) of a --without-job job.
    unit_without_job() {
        case "$without_jobs" in *" $(basename "$(dirname "$1")") "*) return 0 ;; esac
        return 1
    }
    while [ $# -gt 0 ]; do
        case "$1" in
            --overwrite-configs)  overwrite_configs=yes; shift ;;
            --keep-configs)       overwrite_configs=no; shift ;;
            --without-job)
                if [ ! -d "$SCRIPT_DIR/jobs/${2:-}" ] || [ -z "${2:-}" ]; then
                    echo "--without-job: no job '${2:-}' in jobs/"; exit 1
                fi
                without_jobs="$without_jobs$2 "; shift 2 ;;
            *) echo "Unknown install option: $1"; exit 1 ;;
        esac
    done

    if [ "$(id -u)" -ne 0 ]; then
        echo "Error: install must be run as root (sudo ./choco.sh install)"
        exit 1
    fi
    # choco.service and most job units run as User=choco; without the
    # account the daemon cannot start.  Refuse before changing anything.
    if ! id choco >/dev/null 2>&1; then
        echo "Error: choco.service runs as User=choco, which does not exist."
        echo "  Create it (useradd -r -m -s /usr/sbin/nologin choco) and re-run install."
        exit 1
    fi

    # System venv + package
    mkdir -p "$INSTALL_DIR"
    local tmp_src
    tmp_src="$(mktemp -d)"
    rsync -a --exclude='.venv' --exclude='.git' --exclude='.ssl' "$SCRIPT_DIR/" "$tmp_src/"
    python3 -m venv --upgrade-deps "$INSTALL_DIR/.venv"
    # Install dependencies from the lock so a deploy gets exactly the
    # reviewed versions, then choco itself with --no-deps so nothing
    # floats past the pins.  ([jobs] is the scientific stack the timer
    # jobs need; the lock covers core + jobs.)  Fall back to a floating
    # resolve only if the lock is missing.
    if [ -f "$tmp_src/requirements.lock" ]; then
        "$INSTALL_DIR/.venv/bin/pip" install --require-hashes -r "$tmp_src/requirements.lock"
        "$INSTALL_DIR/.venv/bin/pip" install --no-deps "$tmp_src"
        # The lock is the whole venv.  pip never removes what a lock
        # stopped naming, so a dependency choco dropped (ldap3,
        # Flask-SocketIO, ...) would sit in the venv for good, advisories
        # and all, unseen by `audit`, which reads the lock.
        local orphans
        orphans=$("$INSTALL_DIR/.venv/bin/python" - "$tmp_src/requirements.lock" <<'PYEOF'
import re, sys
from importlib.metadata import distributions
norm = lambda n: re.sub(r"[-_.]+", "-", n).lower()
keep = {"choco", "pip", "setuptools", "wheel"}
for line in open(sys.argv[1]):
    m = re.match(r"^([A-Za-z0-9_.-]+)==", line)
    if m:
        keep.add(norm(m.group(1)))
names = {d.metadata["Name"] for d in distributions() if d.metadata["Name"]}
print(" ".join(sorted(n for n in names if norm(n) not in keep)))
PYEOF
)
        if [ -n "$orphans" ]; then
            echo "Removing packages the lock does not name: $orphans"
            "$INSTALL_DIR/.venv/bin/pip" uninstall -y $orphans
        fi
    else
        echo "Warning: requirements.lock missing; installing unpinned versions."
        "$INSTALL_DIR/.venv/bin/pip" install "$tmp_src[jobs]"
    fi
    rm -rf "$tmp_src"

    # CLI: put the venv's `choco` console script (choco/cli.py, the
    # localhost JSON-API client) on PATH.  The daemon is `choco-server`.
    ln -sfn "$INSTALL_DIR/.venv/bin/choco" /usr/local/bin/choco

    # Jobs (one subdir per job: units and Python code; jobs/run-job.sh runs any of them)
    rsync -a --exclude='__pycache__' --exclude='.pytest_cache' \
        "$SCRIPT_DIR/jobs/" "$INSTALL_DIR/jobs/"
    find "$INSTALL_DIR/jobs" -name '*.sh' -exec chmod +x {} +
    # The map lived in jobs/skymap/ until that job was retired: keep that
    # copy rather than download it again (fetch_sky_map checks its hash).
    local map="${SKY_MAP_URL##*/}"
    if [ -f "$INSTALL_DIR/jobs/skymap/$map" ] && [ ! -f "$INSTALL_DIR/jobs/mapmaker/$map" ]; then
        mv "$INSTALL_DIR/jobs/skymap/$map" "$INSTALL_DIR/jobs/mapmaker/$map"
    fi
    retire_jobs
    fetch_sky_map "$INSTALL_DIR/jobs/mapmaker"

    # Config
    mkdir -p "$CONFIG_DIR/configs"
    # Deploy config.yaml: seed on first install, but NEVER silently
    # overwrite a deployed one — it is the production config, edited in
    # place (secrets, service blocks). When the incoming copy differs it
    # is staged next to it as config.yaml.new for manual merging.
    src_config="$SCRIPT_DIR/config.yaml"
    [ -f "$src_config" ] || src_config="$SCRIPT_DIR/config.yaml.template"
    if [ ! -f "$CONFIG_DIR/config.yaml" ]; then
        echo "Seeding $CONFIG_DIR/config.yaml from ${src_config##*/}..."
        cp "$src_config" "$CONFIG_DIR/config.yaml"
        sed -i "s|^configs_dir:.*|configs_dir: $CONFIG_DIR/configs|" "$CONFIG_DIR/config.yaml"
        # The template's secret_key is a placeholder, and choco refuses to
        # start with one (a forged session cookie is a login bypass), so
        # seed a random key now rather than leave the first start to fail.
        if grep -qE '^\s*secret_key:\s*(change-me|dev-key-change-me)?\s*(#.*)?$' "$CONFIG_DIR/config.yaml"; then
            local key
            key=$(openssl rand -hex 32 2>/dev/null || python3 -c 'import secrets; print(secrets.token_hex(32))')
            sed -i "s|^\(\s*secret_key:\).*|\1 $key   # generated by choco.sh install|" "$CONFIG_DIR/config.yaml"
            echo "Generated a random server.secret_key."
        fi
    else
        cp "$src_config" "$CONFIG_DIR/config.yaml.new"
        sed -i "s|^configs_dir:.*|configs_dir: $CONFIG_DIR/configs|" "$CONFIG_DIR/config.yaml.new"
        chmod 600 "$CONFIG_DIR/config.yaml.new"
        if cmp -s "$CONFIG_DIR/config.yaml" "$CONFIG_DIR/config.yaml.new"; then
            rm -f "$CONFIG_DIR/config.yaml.new"
        else
            echo "Kept existing $CONFIG_DIR/config.yaml (differs from the repo copy);"
            echo "  the incoming version is at $CONFIG_DIR/config.yaml.new -- merge by hand."
        fi
    fi
    # Secrets: readable by the daemon's group, by no one else.
    chown root:choco "$CONFIG_DIR/config.yaml"
    chmod 640 "$CONFIG_DIR/config.yaml"
    check_config "$CONFIG_DIR/config.yaml"

    # eop read choco's config.yaml until 2026-10; carry the values it held
    # into eop's own config the first time, so the seed is not a guess.
    if [ ! -f "$CONFIG_DIR/eop.yaml" ] && grep -qE '^\s+intervals_before:' "$CONFIG_DIR/config.yaml"; then
        "$INSTALL_DIR/.venv/bin/python" - "$CONFIG_DIR/config.yaml" "$SCRIPT_DIR/jobs/eop/eop.example.yaml" \
            "$CONFIG_DIR/eop.yaml" <<'PY'
import sys, yaml
old = yaml.safe_load(open(sys.argv[1])) or {}
cfg = yaml.safe_load(open(sys.argv[2]))
eop, server = old.get("eop") or {}, old.get("server") or {}
cfg.update({k: eop[k] for k in ("intervals_before", "intervals_after", "endpoint") if k in eop})
fpga = old.get("fpga_master") or {}
cfg["fpga_master"] = {"host": fpga.get("host", cfg["fpga_master"]["host"]),
                      "port": fpga.get("port", cfg["fpga_master"]["port"])}
scheme = "https" if server.get("ssl", True) else "http"
cfg["choco_url"] = f"{scheme}://localhost:{int(server.get('port', 5000))}"
with open(sys.argv[3], "w") as f:
    f.write("# Carried over from config.yaml by choco.sh install; see jobs/eop/eop.example.yaml.\n")
    yaml.safe_dump(cfg, f, default_flow_style=False, sort_keys=False)
PY
        echo "Wrote $CONFIG_DIR/eop.yaml from the eop values in config.yaml;"
        echo "  remove eop.intervals_before, eop.intervals_after and eop.endpoint from config.yaml."
    fi

    # Seed each job's config (jobs/<job>/<job>.example.yaml -> <job>.yaml)
    # on first install; never overwrite an edited one.
    local example job
    for example in "$SCRIPT_DIR"/jobs/*/*.example.yaml; do
        job="$(basename "$(dirname "$example")")"
        [ "$(basename "$example")" = "$job.example.yaml" ] || continue
        if [ ! -f "$CONFIG_DIR/$job.yaml" ]; then
            cp "$example" "$CONFIG_DIR/$job.yaml"
            echo "Seeded $CONFIG_DIR/$job.yaml from jobs/$job/$job.example.yaml -- edit before use"
        fi
    done

    # Seed or overwrite kotekan configs from repo.  The wiring tables are
    # excluded from every copy here and handled separately below -- they are
    # deployment data, not repo artifacts, so even an explicit
    # --overwrite-configs must not replace them.
    if [ -d "$SCRIPT_DIR/configs" ]; then
        if [ -z "$(ls -A "$CONFIG_DIR/configs" 2>/dev/null)" ]; then
            copy_repo_configs
            echo "Copied initial configs to $CONFIG_DIR/configs"
        else
            if [ -z "$overwrite_configs" ]; then
                read -rp "Configs already exist in $CONFIG_DIR/configs. Overwrite? [y/N] " answer
                case "$answer" in
                    [yY]*) overwrite_configs=yes ;;
                    *)     overwrite_configs=no ;;
                esac
            fi
            if [ "$overwrite_configs" = "yes" ]; then
                copy_repo_configs
                echo "Overwritten configs in $CONFIG_DIR/configs"
            else
                echo "Keeping existing configs in $CONFIG_DIR/configs"
            fi
        fi
    fi
    deploy_wiring_tables
    # The daemon writes the library, nodes.yaml, vars.yaml and .updatable/.
    chown -R choco:choco "$CONFIG_DIR/configs"

    # Network
    ensure_iptables
    apt install -y iptables-persistent
    netfilter-persistent save

    # Preflight: the config must load under the code just installed (a key
    # this version retires is refused at startup), checked before anything
    # is restarted so a stale config costs a re-run, not an outage.
    if ! "$INSTALL_DIR/.venv/bin/python" -c 'import sys; from choco.app import load_config; load_config(sys.argv[1])' \
            "$CONFIG_DIR/config.yaml"; then
        echo ""
        echo "Error: this version refuses $CONFIG_DIR/config.yaml (see above)."
        echo "  Fix it and re-run install.  Nothing has been restarted."
        exit 1
    fi

    # systemd units: main service + any job units (jobs/<name>/choco-*.{service,timer})
    cp "$SCRIPT_DIR/jobs/choco.service" /etc/systemd/system/
    cp "$SCRIPT_DIR"/jobs/*/choco-*.{service,timer} /etc/systemd/system/ 2>/dev/null || true
    # A --without-job job's units go, enabled links first (disable needs
    # the unit file to find them): another host runs that job.
    for unit in "$SCRIPT_DIR"/jobs/*/choco-*.{service,timer}; do
        [ -f "$unit" ] && unit_without_job "$unit" || continue
        systemctl disable --now "$(basename "$unit")" 2>/dev/null || true
        rm -f "/etc/systemd/system/$(basename "$unit")"
    done
    # `systemctl set-property` (an operator raising a memory line mid-run,
    # say) writes a drop-in under /run or /etc/systemd/system.control that
    # outranks the unit file -- silently, and across a daemon-reload -- so
    # a limit raised that way would pin a freshly installed unit to the
    # old value.  The unit file in the repo is the source of truth: drop
    # those overrides, saying what they held so a value meant to stay can
    # be moved into the unit.
    for unit in "$SCRIPT_DIR"/jobs/choco.service "$SCRIPT_DIR"/jobs/*/choco-*.{service,timer}; do
        [ -f "$unit" ] || continue
        for d in /run/systemd/system.control /etc/systemd/system.control; do
            d="$d/$(basename "$unit").d"
            if [ -d "$d" ]; then
                echo "Removing set-property overrides on $(basename "$unit") (the unit file now rules):"
                grep -h -v '^#' "$d"/*.conf 2>/dev/null | grep -v '^\[' | sed 's/^/    /'
                rm -rf "$d"
            fi
        done
    done
    systemctl daemon-reload
    # Ask systemd, not the filesystem, whether anything still overrides a
    # unit: this catches a control directory that moved as well as an
    # operator's `systemctl edit` drop-in, which is left alone on purpose.
    for unit in "$SCRIPT_DIR"/jobs/choco.service "$SCRIPT_DIR"/jobs/*/choco-*.{service,timer}; do
        [ -f "$unit" ] || continue
        dropins=$(systemctl show -p DropInPaths --value "$(basename "$unit")" 2>/dev/null)
        if [ -n "$dropins" ]; then
            echo "Warning: $(basename "$unit") is still overridden by: $dropins"
        fi
    done

    # Enable job services WITHOUT starting them (enable only creates their
    # WantedBy=choco.service links): the jobs run when choco (re)starts
    # below and on their timers.  Starting a oneshot here would block the
    # install on a full job run — indefinitely, for a unit that combines
    # Restart= with no start-rate limit (oneshot units have no start
    # timeout) — and a job failing for environmental reasons (data file
    # not there yet, FPGA master unreachable) must not abort an install.
    for unit in "$SCRIPT_DIR"/jobs/*/choco-*.service; do
        # Only units that declare [Install] (WantedBy=choco.service, i.e.
        # "run on choco start") can be enabled; timer-only units such as
        # choco-waterfall.service are static, and systemctl enable on one
        # just prints a long "no installation config" notice.
        if [ -f "$unit" ] && ! unit_without_job "$unit" && grep -q '^\[Install\]' "$unit"; then
            systemctl enable "$(basename "$unit")"
        fi
    done
    # Timers are safe to start: that only schedules the job.
    for unit in "$SCRIPT_DIR"/jobs/*/choco-*.timer; do
        [ -f "$unit" ] && ! unit_without_job "$unit" || continue
        systemctl enable --now "$(basename "$unit")"
    done

    systemctl enable choco
    systemctl restart choco

    # Optional host tool: node pages render kotekan's pipeline graph
    # through the graphviz CLI, falling back to raw dot text without it.
    if ! command -v dot >/dev/null 2>&1; then
        echo ""
        echo "Note: graphviz (dot) not found -- pipeline graphs on node pages"
        echo "  will show raw dot text.  apt install graphviz to render them."
    fi

    # The FPGA page reads the digital-gain archive through h5py, in a
    # subprocess (choco.h5read).  It ships in the [jobs] extra, which
    # this installer pulls in, so this only fires on an odd install.
    if ! "$INSTALL_DIR/.venv/bin/python" -c "import h5py" >/dev/null 2>&1; then
        echo ""
        echo "Note: h5py not importable -- the FPGA page's digital-gain card"
        echo "  will report the archive as unavailable.  Reinstall with the"
        echo "  [jobs] extra to enable it."
    fi

    echo ""
    echo "choco installed and running."
    echo "  Config:  $CONFIG_DIR/config.yaml"
    echo "  Configs: $CONFIG_DIR/configs/"
    echo "  Status:  sudo systemctl status choco"
    echo "  Logs:    sudo journalctl -u choco -f"
    echo "  CLI:     choco nodes        (choco --help for the rest)"
}

cmd_uninstall() {
    if [ "$(id -u)" -ne 0 ]; then
        echo "Error: uninstall must be run as root (sudo ./choco.sh uninstall)"
        exit 1
    fi

    # systemd
    if systemctl is-active --quiet choco 2>/dev/null; then
        systemctl stop choco
    fi
    systemctl disable choco 2>/dev/null || true
    for unit in /etc/systemd/system/choco-*.{service,timer}; do
        [ -f "$unit" ] && systemctl disable --now "$(basename "$unit")" 2>/dev/null || true
    done
    rm -f /etc/systemd/system/choco.service
    rm -f /etc/systemd/system/choco-*.{service,timer}
    systemctl daemon-reload

    # iptables
    iptables -t nat -D PREROUTING -p tcp --dport 443 -j REDIRECT --to-port 5000 2>/dev/null || true
    iptables -t nat -D PREROUTING -p tcp --dport 80 -j REDIRECT --to-port 8080 2>/dev/null || true
    netfilter-persistent save 2>/dev/null || true

    # Application (and the CLI symlink, if it is ours)
    if [ "$(readlink /usr/local/bin/choco 2>/dev/null)" = "$INSTALL_DIR/.venv/bin/choco" ]; then
        rm -f /usr/local/bin/choco
    fi
    rm -rf "$INSTALL_DIR"

    echo "Removed systemd service, iptables rules, and $INSTALL_DIR"
    echo "Config preserved at $CONFIG_DIR (remove manually if desired)"
}

cmd_run() {
    if [ "$(id -u)" -ne 0 ]; then
        echo "Error: run must be run as root (sudo ./choco.sh run)"
        exit 1
    fi

    ensure_local_venv

    if [ ! -f "$SCRIPT_DIR/config.yaml" ]; then
        echo "Error: config.yaml not found (copy from config.yaml.template)"
        exit 1
    fi

    check_ports 5000 8080
    ensure_iptables

    # Drop back to invoking user so choco can access user-owned files (.ssl, etc.).
    # From a root login there is no one to drop back to: run as root.
    if [ -n "${SUDO_USER:-}" ]; then
        exec sudo -u "$SUDO_USER" "$SCRIPT_DIR/.venv/bin/choco-server" "${@:-$SCRIPT_DIR/config.yaml}"
    fi
    exec "$SCRIPT_DIR/.venv/bin/choco-server" "${@:-$SCRIPT_DIR/config.yaml}"
}

cmd_develop() {
    # Unlike `run`, this needs no root: dev mode binds loopback, so there
    # are no iptables redirects to install and no privileged port to
    # claim.  If invoked under sudo anyway, drop back to the real user
    # so .venv/ and dev/ don't silently become root-owned (which would
    # then break `./choco.sh test`).
    if [ "$(id -u)" -eq 0 ] && [ -n "${SUDO_USER:-}" ]; then
        echo "develop needs no root — re-running as $SUDO_USER"
        exec sudo -u "$SUDO_USER" "$SCRIPT_DIR/choco.sh" develop "$@"
    fi

    ensure_local_venv

    local dev_dir="$SCRIPT_DIR/dev"
    local dev_config="$dev_dir/config.yaml"
    local dev_configs="$dev_dir/configs"

    # Seeded once, then left alone — same rule as config.yaml and
    # pdb_map.csv.  Edit the files to change the dev setup; there are no
    # flags, because the file is the source of truth everywhere else in
    # choco too.
    mkdir -p "$dev_configs/dev"

    if [ ! -f "$dev_config" ]; then
        echo "Seeding $dev_config"
        cat > "$dev_config" <<EOF
# choco development config — created by ./choco.sh develop.
# Gitignored; edit freely.  Delete it to have develop re-seed.
server:
  host: 127.0.0.1                 # loopback only: dev_auth means no auth
  port: 5000
  secret_key: dev-only-not-a-secret
  log_level: DEBUG
  ssl: false                      # plain HTTP — no cert warning
  dev_auth: dev                   # auto-login, CSRF off (loopback only)
  http_redirect_port:             # empty: no second listener

configs_dir: $dev_configs
state_dir: $dev_dir/state       # where a dev instance reads job state (and writes manual flags, and its node modes)

kotekan:
  timeout: 10

sync:
  poll_interval: 5
  restart_timeout: 10
  max_concurrent_pushes: 2

# fpga_master / pdb are deliberately absent: a dev instance should not
# poll (let alone control) the real F-engine or the power boards.  Their
# badges render as "unconfigured" and no greenlet spawns.
EOF
    fi

    if [ ! -f "$dev_configs/nodes.yaml" ]; then
        echo "Seeding $dev_configs/nodes.yaml"
        cat > "$dev_configs/nodes.yaml" <<'EOF'
# Dev registry: one node, pointed at a kotekan you run locally.
# `started` is only the pre-discovery default — discover_node_states()
# overwrites it from the node's real /status at startup, unless the node
# returns to normal mode with the value it had.
groups:
  dev:
    local:
      host: 127.0.0.1
      port: 12048
      started: false
EOF
    fi

    if [ ! -f "$dev_configs/dev/local.yaml" ]; then
        echo "Seeding $dev_configs/dev/local.yaml"
        cat > "$dev_configs/dev/local.yaml" <<'EOF'
# Base kotekan config for the local dev node.  Placeholder: replace with
# a real pipeline config (kotekan/config/*.yaml) once kotekan is
# listening on 127.0.0.1:12048.  It only needs to be loadable YAML for
# the node to appear in the UI.
log_level: info
EOF
    fi

    # The config file is authoritative for the port, so read it back
    # rather than assuming 5000 — the operator may well have edited it.
    local port
    port=$("$SCRIPT_DIR/.venv/bin/python" -c \
        "import yaml,sys; print((yaml.safe_load(open(sys.argv[1])) or {}).get('server',{}).get('port',5000))" \
        "$dev_config")
    check_ports "$port"

    echo ""
    echo "Starting choco in DEV MODE (no auth, no CSRF, loopback only)."
    echo "  URL:      http://127.0.0.1:$port"
    echo "  Tunnel:   ssh -N -L 8443:localhost:$port <user>@<this-host>"
    echo "            then browse http://localhost:8443"
    echo "  Configs:  $dev_configs"
    echo "  CLI:      CHOCO_URL=http://127.0.0.1:$port $SCRIPT_DIR/.venv/bin/choco nodes"
    echo ""
    exec "$SCRIPT_DIR/.venv/bin/choco-server" "$dev_config"
}

cmd_test() {
    ensure_local_venv
    # Every suite runs, whatever the one before it did: a failure in one
    # must not hide the others, and "-k" matches tests in one suite only
    # (pytest exits 5 where it selects nothing).
    local ini rc failed=0
    run_suite() {
        rc=0
        "$@" || rc=$?
        if [ "$rc" -ne 0 ] && [ "$rc" -ne 5 ]; then failed=1; fi
    }
    run_suite "$SCRIPT_DIR/.venv/bin/pytest" "$SCRIPT_DIR/tests" -v "$@"
    # Each job suite has its own pytest.ini (pythonpath, testpaths; two
    # jobs have a reduce.py, so they cannot share a rootdir), and every
    # job that has one runs: a new job's tests are not left out.
    for ini in "$SCRIPT_DIR"/jobs/*/pytest.ini; do
        cd "$(dirname "$ini")"
        run_suite "$SCRIPT_DIR/.venv/bin/pytest" -v "$@"
    done
    return "$failed"
}

cmd_lock() {
    # Regenerate requirements.lock: the pinned production dependency set
    # (core + [jobs], no dev tools), resolved fresh in a scratch venv so
    # dev-only packages can't leak in — then hash-locked: each pin lists
    # the sha256 of every artifact PyPI serves for that version (all
    # platform wheels + the sdist), so installs run --require-hashes and
    # refuse a substituted or tampered file even at the right version,
    # while still installing on any platform.  Run after editing
    # pyproject dependencies, review the diff, and commit the result.
    local tmp
    tmp="$(mktemp -d)"
    trap 'rm -rf "$tmp"' RETURN
    echo "Resolving production dependency set in a scratch venv..."
    python3 -m venv --upgrade-deps "$tmp/venv"
    "$tmp/venv/bin/pip" install -q "$SCRIPT_DIR[jobs]"
    # --all keeps pip itself in the freeze: pip is the tool that verifies
    # the hashes, so it gets pinned, hash-locked, and audited like any
    # other dependency (the scratch venv's --upgrade-deps means the pin
    # is current, not whatever the OS seeded).
    "$tmp/venv/bin/pip" freeze --all --exclude-editable \
        | grep -vE '^(choco(==| @ )|setuptools==|wheel==)' > "$tmp/pins"
    echo "Fetching artifact hashes from PyPI for $(wc -l < "$tmp/pins") pins..."
    python3 - "$tmp/pins" > "$SCRIPT_DIR/requirements.lock" <<'PYEOF'
import json, re, sys, urllib.request

pins = [ln.strip() for ln in open(sys.argv[1]) if "==" in ln]
print("# Pinned production dependencies (core + [jobs] extra), hash-locked.")
print("# Each pin lists the sha256 of every artifact PyPI serves for that")
print("# version, so `pip install --require-hashes` (what choco.sh runs)")
print("# refuses a substituted or tampered file even at the same version.")
print("# Regenerate with: ./choco.sh lock   (then review the diff and commit)")
for pin in sorted(pins, key=str.lower):
    name, version = pin.split("==")
    url = (f"https://pypi.org/pypi/"
           f"{re.sub(r'[-_.]+', '-', name).lower()}/{version}/json")
    with urllib.request.urlopen(url, timeout=30) as resp:
        files = json.load(resp)["urls"]
    hashes = sorted({f["digests"]["sha256"] for f in files})
    if not hashes:
        raise SystemExit(f"no artifacts on PyPI for {pin}")
    print(f"{pin} \\")
    print(" \\\n".join(f"    --hash=sha256:{h}" for h in hashes))
PYEOF
    echo "Wrote $SCRIPT_DIR/requirements.lock:"
    grep -c '==' "$SCRIPT_DIR/requirements.lock" | xargs echo "  pinned packages:"
    grep -c -- '--hash=' "$SCRIPT_DIR/requirements.lock" | xargs echo "  artifact hashes:"
}

cmd_audit() {
    # Check every requirements.lock pin against the latest PyPI release
    # and the OSV vulnerability database (osv.dev aggregates PyPI's
    # advisory feed + GitHub advisories).  Read-only and stdlib-only —
    # nothing is installed or changed.  To act on findings: bump with
    # ./choco.sh lock, review the diff, run tests, commit.
    python3 - "$SCRIPT_DIR/requirements.lock" "$INSTALL_DIR/.venv" <<'PYEOF'
import glob, json, re, sys, urllib.request
from importlib.metadata import distributions

def get(url, payload=None):
    req = urllib.request.Request(
        url, data=payload,
        headers={"Content-Type": "application/json"} if payload else {})
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.load(resp)

pins = []
for ln in open(sys.argv[1]):
    m = re.match(r"^([A-Za-z0-9_.-]+)==(\S+?)\s*\\?$", ln)
    if m:
        pins.append(m.groups())

stale, vulnerable = [], []
for name, version in pins:
    canon = re.sub(r"[-_.]+", "-", name).lower()
    latest = get(f"https://pypi.org/pypi/{canon}/json")["info"]["version"]
    osv = get("https://api.osv.dev/v1/query", json.dumps(
        {"package": {"name": canon, "ecosystem": "PyPI"},
         "version": version}).encode())
    vulns = [v["id"] for v in (osv.get("vulns") or [])]
    notes = []
    if vulns:
        notes.append("VULNERABLE: " + ", ".join(vulns))
        vulnerable.append(name)
    if latest != version:
        notes.append(f"latest: {latest}")
        stale.append(name)
    print(f"  {name + '==' + version:<44s} {'; '.join(notes) or 'ok'}")

# The installed venv, if there is one we can read: packages the lock does
# not name are leftovers of an earlier stack (install removes them now,
# but an older install left them) and get the same OSV check.
canon = lambda n: re.sub(r"[-_.]+", "-", n).lower()
locked = {canon(n) for n, _ in pins} | {"choco", "pip", "setuptools", "wheel"}
site = glob.glob(f"{sys.argv[2]}/lib/python*/site-packages")
orphans = sorted({(d.metadata["Name"], d.version) for d in distributions(path=site)
                  if d.metadata["Name"] and canon(d.metadata["Name"]) not in locked})
bad_orphans = []
if orphans:
    print(f"\nInstalled in {sys.argv[2]} but not in the lock (reinstall removes them):")
    for name, version in orphans:
        osv = get("https://api.osv.dev/v1/query", json.dumps(
            {"package": {"name": canon(name), "ecosystem": "PyPI"},
             "version": version}).encode())
        vulns = [v["id"] for v in (osv.get("vulns") or [])]
        if vulns:
            bad_orphans.append(name)
        print(f"  {name + '==' + version:<44s} "
              f"{'VULNERABLE: ' + ', '.join(vulns) if vulns else 'no advisories'}")

print()
if vulnerable:
    print(f"{len(vulnerable)} pin(s) have known advisories: "
          f"{', '.join(vulnerable)} — run ./choco.sh lock to bump, "
          f"review, test, commit.")
if stale:
    print(f"{len(stale)} pin(s) behind latest: {', '.join(stale)}")
if bad_orphans:
    print(f"{len(bad_orphans)} leftover package(s) have known advisories: "
          f"{', '.join(bad_orphans)} — run ./choco.sh install to remove them.")
if not vulnerable and not stale and not orphans:
    print("All pins are the latest release with no known advisories, "
          "and the venv holds nothing else.")
sys.exit(1 if vulnerable or bad_orphans else 0)
PYEOF
}

cmd_help() {
    echo "Usage: ./choco.sh <command> [args...]"
    echo ""
    echo "Commands:"
    echo "  install     System install to $INSTALL_DIR and start daemon (requires root)"
    echo "                --overwrite-configs   Overwrite existing configs without prompting"
    echo "                --keep-configs        Keep existing configs without prompting"
    echo "                --without-job <job>   Install no units for a job another host runs (repeatable)"
    echo "  uninstall   Remove daemon, iptables rules, and $INSTALL_DIR (requires root)"
    echo "  run         Run choco locally against config.yaml (requires root; extra args forwarded)"
    echo "  develop     Run a loopback-only dev instance: no auth, no TLS, dev/ configs (no root)"
    echo "  test        Run tests (extra args forwarded to pytest)"
    echo "  lock        Regenerate requirements.lock (pinned production deps)"
    echo "  audit       Check lock pins, and the venv's leftovers, against latest PyPI + OSV advisories"
    echo "  help        Show this message"
    echo ""
    echo "Once installed, the 'choco' command (choco/cli.py) talks to the running"
    echo "daemon over its localhost API: choco --help"
}

case "${1:-help}" in
    install)   shift; cmd_install "$@" ;;
    uninstall) cmd_uninstall ;;
    run)       shift; cmd_run "$@" ;;
    develop)   shift; cmd_develop "$@" ;;
    test)      shift; cmd_test "$@" ;;
    lock)      cmd_lock ;;
    audit)     cmd_audit ;;
    help|*)    cmd_help ;;
esac
