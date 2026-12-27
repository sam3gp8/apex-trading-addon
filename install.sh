#!/usr/bin/env bash
# ╔══════════════════════════════════════════════════════════════════════╗
# ║          APEX Trading AI — Self-Installer for Home Assistant OS      ║
# ╚══════════════════════════════════════════════════════════════════════╝
#
# USAGE (run from your HA host terminal or via SSH):
#   curl -fsSL https://raw.githubusercontent.com/sam3gp8/apex-trading-addon/main/install.sh | bash
#
#   Or if you downloaded this file:
#   chmod +x install.sh && ./install.sh
#
# REQUIREMENTS:
#   - Home Assistant OS or Home Assistant Supervised
#   - SSH access to your HA host (or use the Terminal & SSH add-on)
#   - Internet access from the HA host

set -euo pipefail

# ── COLOURS ────────────────────────────────────────────────────────────
RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'
CYAN='\033[0;36m'; BOLD='\033[1m'; RESET='\033[0m'
PURPLE='\033[0;35m'

ok()   { echo -e "${GREEN}  ✓${RESET} $*"; }
info() { echo -e "${CYAN}  ⓘ${RESET} $*"; }
warn() { echo -e "${YELLOW}  ⚠${RESET} $*"; }
err()  { echo -e "${RED}  ✗ ERROR:${RESET} $*" >&2; }
step() { echo -e "\n${BOLD}${PURPLE}══ $* ${RESET}"; }
banner() {
  echo -e "${CYAN}"
  echo '  ███████████████████████████████████████████'
  echo '  █                                         █'
  echo '  █   ▄▄▄    ██████  ███████ ██   ██       █'
  echo '  █  ██  ██  ██   ██ ██      ╚██ ██        █'
  echo '  █  ██████  ██████  █████    ████         █'
  echo '  █  ██  ██  ██      ██        ██          █'
  echo '  █  ██  ██  ██      ███████   ██          █'
  echo '  █                                         █'
  echo '  █   AI Trading Intelligence for HAOS      █'
  echo '  ███████████████████████████████████████████'
  echo -e "${RESET}"
}

# ── CONFIG ─────────────────────────────────────────────────────────────
ADDON_SLUG="apex_trading"
ADDON_DIR="/addons/${ADDON_SLUG}"
REPO_URL="${APEX_REPO_URL:-https://github.com/sam3gp8/apex-trading-addon}"
RELEASE_ZIP="${APEX_ZIP_URL:-${REPO_URL}/archive/refs/heads/main.zip}"
TEMP_DIR="$(mktemp -d /tmp/apex_install.XXXXXX)"
HA_CONFIG_DIR="/homeassistant"
[ -d "${HA_CONFIG_DIR}" ] || HA_CONFIG_DIR="/config"
DATA_DIR="${HA_CONFIG_DIR}/apex_trading"   # the add-on sees this as /config/apex_trading
HA_ADDONS_DIR="/addons"

# ── CLEANUP ON EXIT ─────────────────────────────────────────────────────
cleanup() { rm -rf "${TEMP_DIR}"; }
trap cleanup EXIT

# ── DETECT ENVIRONMENT ──────────────────────────────────────────────────
detect_environment() {
  step "Detecting Environment"

  # Check if running on HAOS/Supervised
  if [ -f /etc/os-release ]; then
    source /etc/os-release 2>/dev/null || true
    if echo "${ID:-}" | grep -qi "haos\|homeassistant"; then
      ok "Detected: Home Assistant OS"
      ENV_TYPE="haos"
    elif [ -f /usr/bin/hassio ] || [ -f /usr/local/bin/hassio ]; then
      ok "Detected: Home Assistant Supervised"
      ENV_TYPE="supervised"
    else
      warn "OS: ${PRETTY_NAME:-Unknown}. Attempting installation anyway."
      ENV_TYPE="unknown"
    fi
  elif command -v hassio &>/dev/null; then
    ok "Detected: Home Assistant (hassio CLI available)"
    ENV_TYPE="supervised"
  else
    err "Cannot detect Home Assistant environment."
    err "Run this script on your HA host via SSH or the Terminal add-on."
    exit 1
  fi

  # Check for required tools
  for tool in curl unzip cp mkdir; do
    if command -v "$tool" &>/dev/null; then
      ok "Found: $tool"
    else
      err "Required tool not found: $tool"
      exit 1
    fi
  done
}

# ── CHECK EXISTING INSTALLATION ─────────────────────────────────────────
check_existing() {
  step "Checking for Existing Installation"
  if [ -d "${ADDON_DIR}" ]; then
    warn "APEX is already installed at ${ADDON_DIR}"
    echo -n -e "  ${YELLOW}Overwrite/upgrade existing installation? [y/N]${RESET} "
    # When piped from curl, stdin is the script itself, so ask the terminal.
    response=""
    if [ -t 0 ]; then
      read -r response || true
    elif { : < /dev/tty; } 2>/dev/null; then
      read -r response < /dev/tty || true
    else
      echo ""
      warn "No terminal available to confirm the upgrade."
    fi
    if [[ ! "$response" =~ ^[Yy]$ ]]; then
      info "Installation cancelled. Existing installation preserved."
      exit 0
    fi
    info "Upgrading existing installation..."
    # Back up existing data
    if [ -d "${DATA_DIR}" ]; then
      BACKUP_DIR="${DATA_DIR}_backup_$(date +%Y%m%d_%H%M%S)"
      if ! cp -a "${DATA_DIR}" "${BACKUP_DIR}"; then
        err "Could not back up ${DATA_DIR}. Nothing was changed."
        exit 1
      fi
      ok "Data backed up to: ${BACKUP_DIR}"
    fi
  else
    ok "No existing installation found — fresh install"
  fi
}

# ── DOWNLOAD ────────────────────────────────────────────────────────────
download_addon() {
  step "Downloading APEX Trading AI"

  # Check if files were provided locally (e.g., extracted zip)
  # BASH_SOURCE is not a real file when the script is piped from curl.
  SCRIPT_DIR=""
  if [ -f "${BASH_SOURCE[0]:-}" ]; then
    SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
  fi
  if [ -n "${SCRIPT_DIR}" ] && [ -f "${SCRIPT_DIR}/apex_trading/config.yaml" ]; then
    info "Using local files from: ${SCRIPT_DIR}"
    SOURCE_DIR="${SCRIPT_DIR}"
    return 0
  fi

  info "Downloading from: ${RELEASE_ZIP}"
  if curl -fsSL --progress-bar "${RELEASE_ZIP}" -o "${TEMP_DIR}/apex.zip"; then
    ok "Download complete"
  else
    err "Download failed. Check your internet connection and the repository URL."
    err "URL attempted: ${RELEASE_ZIP}"
    exit 1
  fi

  info "Extracting..."
  unzip -q "${TEMP_DIR}/apex.zip" -d "${TEMP_DIR}/extracted"

  # Find the extracted directory (handles GitHub's nested folder)
  CONFIG_FILE=$(find "${TEMP_DIR}/extracted" -maxdepth 3 -name "config.yaml" -path "*/apex_trading/config.yaml" | head -1)
  if [ -z "${CONFIG_FILE}" ]; then
    err "Could not find addon files in the downloaded archive."
    ls -la "${TEMP_DIR}/extracted/" || true
    exit 1
  fi

  SOURCE_DIR="$(dirname "$(dirname "${CONFIG_FILE}")")"
  ok "Extracted"
}

# ── INSTALL ─────────────────────────────────────────────────────────────
install_addon() {
  step "Installing Add-on Files"

  mkdir -p "${HA_ADDONS_DIR}"
  mkdir -p "${ADDON_DIR}"

  cp -r "${SOURCE_DIR}/apex_trading/." "${ADDON_DIR}/"
  chmod +x "${ADDON_DIR}/rootfs/opt/apex/run.sh" "${ADDON_DIR}/rootfs/opt/apex/server.py"

  VERSION="$(sed -n 's/^version: *"\(.*\)"/\1/p' "${ADDON_DIR}/config.yaml")"
  ok "Version ${VERSION} installed to: ${ADDON_DIR}"
}

# ── HASSIO API ──────────────────────────────────────────────────────────
reload_addons() {
  step "Registering Add-on with Home Assistant"

  # Try hassio CLI first
  if command -v hassio &>/dev/null; then
    info "Using hassio CLI to reload add-ons..."
    if hassio addons reload 2>/dev/null; then
      ok "Add-ons reloaded via hassio CLI"
      return 0
    fi
  fi

  # Try ha CLI (newer HAOS)
  if command -v ha &>/dev/null; then
    info "Using ha CLI to reload add-ons..."
    if ha addons reload 2>/dev/null; then
      ok "Add-ons reloaded via ha CLI"
      return 0
    fi
  fi

  # Try supervisord API directly
  if [ -S /var/run/supervisor.sock ] || [ -f /run/supervisor.sock ]; then
    info "Trying Supervisor API..."
    SOCK="/var/run/supervisor.sock"
    [ -f /run/supervisor.sock ] && SOCK="/run/supervisor.sock"
    if curl -sf --unix-socket "${SOCK}" "http://localhost/addons/reload" -X POST &>/dev/null; then
      ok "Add-ons reloaded via Supervisor API"
      return 0
    fi
  fi

  warn "Could not auto-reload add-ons. You'll need to manually trigger a reload."
  info "In HA UI: Settings → Add-ons → ⋮ → Check for updates, OR restart HA."
}

# ── OPTIONAL: ADD REPOSITORY ────────────────────────────────────────────
add_repository() {
  step "Adding Repository to Home Assistant"
  # The local addon doesn't need a repo entry, but inform user
  info "Local add-ons (in /addons/) don't require repository configuration."
  ok "Your add-on will appear as a 'Local add-on' in the store."
}

# ── POST-INSTALL INSTRUCTIONS ───────────────────────────────────────────
show_completion() {
  echo ""
  echo -e "${GREEN}╔══════════════════════════════════════════════════════════╗${RESET}"
  echo -e "${GREEN}║         APEX Trading AI — Installation Complete!          ║${RESET}"
  echo -e "${GREEN}╚══════════════════════════════════════════════════════════╝${RESET}"
  echo ""
  echo -e "${BOLD}Next Steps:${RESET}"
  echo ""
  echo -e "  ${CYAN}1.${RESET} ${BOLD}Open Home Assistant${RESET}"
  echo -e "     Go to: Settings → Add-ons → Add-on Store"
  echo ""
  echo -e "  ${CYAN}2.${RESET} ${BOLD}Find APEX Trading AI${RESET}"
  echo -e "     Look under 'Local add-ons' or refresh the page"
  echo -e "     If not visible: click ⋮ → Check for updates → Refresh"
  echo ""
  echo -e "  ${CYAN}3.${RESET} ${BOLD}Install & Configure${RESET}"
  echo -e "     Click APEX Trading AI → Install"
  echo -e "     Go to the Configuration tab and set:"
  echo -e "       • ${YELLOW}anthropic_api_key${RESET}: your sk-ant-... key"
  echo -e "       • ${YELLOW}data_source_1${RESET}: yahoo (free, no key needed)"
  echo -e "       • ${YELLOW}trading_mode${RESET}: paper (safe to start)"
  echo ""
  echo -e "  ${CYAN}4.${RESET} ${BOLD}Start the Add-on${RESET}"
  echo -e "     Click Start → Open Web UI"
  echo -e "     Or navigate to: ${CYAN}http://$(hostname -I | awk '{print $1}' 2>/dev/null || echo 'your-ha-ip'):7123${RESET}"
  echo ""
  echo -e "  ${CYAN}5.${RESET} ${BOLD}Set Your Capital${RESET}"
  echo -e "     In the sidebar Capital panel → enter your balance → Set"
  echo ""
  echo -e "${BOLD}File Locations:${RESET}"
  echo -e "  Add-on:  ${ADDON_DIR}"
  echo -e "  Data:    ${DATA_DIR}/ (created on first start)"
  echo ""
  echo -e "${BOLD}Uninstall:${RESET}"
  echo -e "  rm -rf ${ADDON_DIR}"
  echo -e "  (data is preserved in ${DATA_DIR}/)"
  echo ""
  echo -e "${YELLOW}Need help?${RESET} See README.md or open an issue on GitHub."
  echo ""
}

# ── MAIN ────────────────────────────────────────────────────────────────
main() {
  banner
  echo -e "${BOLD}APEX Trading AI Self-Installer${RESET}"
  echo -e "This script installs APEX as a local Home Assistant add-on."
  echo ""

  # Check we're running as root (required on HAOS)
  if [ "$(id -u)" -ne 0 ]; then
    warn "Not running as root. Some operations may fail."
    warn "On HAOS Terminal: you are automatically root. Via SSH: use sudo."
  fi

  detect_environment
  check_existing
  download_addon
  install_addon
  add_repository
  reload_addons
  show_completion
}

main "$@"
