#!/bin/bash

# To properly use this bootstrap, one needs
# 1. Download it using curl or wget http://${REMOTE_DUMP_HOST}:8080/api/v1/diagnostic/tools/diag-bootstrap.sh
# 2. Source it in local entry_point
# 3. Append X_JAVA_ARGS variable that it produces to java startup parameters
# 4. After java process finishes, call function send_crash_dump
# 5. When this script is not in the folder where diagnostic agent is unzipped, set NC_DIAGNOSTIC_HOME to that folder.
#    If it is unset, NC_DIAGNOSTIC_FOLDER or the legacy PROFILER_FOLDER is used instead

ALREADY_UPDATED="$1"

function diagnostic_logs_folder() {
  printf "%s" "${NC_DIAGNOSTIC_LOGS_FOLDER:-/tmp/diagnostic}"
}

# This one is needed for logging. so, create it as soon as possible
mkdir -p "$(diagnostic_logs_folder)/log"
esc_log_level="${ESC_LOG_LEVEL:-error}"

function diagnostic_log() {
  echo "$(diagnostic_logs_folder)/log/$(TZ=UTC date +%Y%m%d)".log
}
export -f diagnostic_log

write_esc_log () {
  if [ "$(type -t diagnostic_log)" = 'function' ]; then
    echo "$1" >> "$(diagnostic_log)"
  fi
  if [[ "${esc_log_level}" == "debug" ]] ; then
    echo "$1"
  fi
}
export -f write_esc_log

function download_file() {
  local filePath=$1
  local targetFile=$2
  if [[ "${REMOTE_STATIC_HOST}" != "" ]] ; then
    if [ "${TLS_ENABLED}" = "true" ]; then
      protocol="https"
    else
      protocol="http"
    fi
    local url="${protocol}://${REMOTE_STATIC_HOST}:8080${filePath}"
    write_esc_log "Try to download ESC agent from ${url}"

    local response_code="-1";
    response_code=$(curl  --connect-timeout 1 --write-out '%{http_code}' \
                      "${url}" --location --output "${targetFile}" "-s") || true
    if [[ "${response_code}" == "200" ]] ; then
      chmod a+rwx "${targetFile}"
      write_esc_log "INFO :${targetFile} has been downloaded"
    else
      write_esc_log "WARNING: Failed to download ${targetFile}"
      export DOWNLOAD_SUCCESSFUL=false;
    fi
  else
    write_esc_log "REMOTE_STATIC_HOST and REMOTE_DUMP_HOST are empty. can not download ${targetFile}"
    export DOWNLOAD_SUCCESSFUL=false;
  fi
}

write_esc_log "Start loading and initializing ESC agent scripts"

export DOWNLOAD_SUCCESSFUL=true;

function has_installed_agent() {
  [[ -f "$1/diag-lib.sh" && -f "$1/lib/agent.jar" ]]
}

# A blank variable counts as unset, as in diagtools and the agent
for folder_variable in NC_DIAGNOSTIC_HOME NC_DIAGNOSTIC_FOLDER PROFILER_FOLDER; do
  if [[ -z "${!folder_variable//[[:space:]]/}" ]]; then
    unset "${folder_variable}"
  fi
done

# NC_DIAGNOSTIC_HOME is where the agent is installed: diag-lib.sh, diagtools, lib/agent.jar and config/.
# The image may keep it read-only.
# NC_DIAGNOSTIC_FOLDER is where the agent writes at runtime: properties/, localdump/, pod.name and the lock file.
# A container with a read-only root filesystem mounts an emptyDir or a tmpfs at /app/ncdiag for it.
bootstrap_folder="$(cd "$(realpath "$(dirname "${BASH_SOURCE[0]}")")" && pwd)"
if [[ -z "${NC_DIAGNOSTIC_HOME}" ]]; then
  # An image that sets only NC_DIAGNOSTIC_FOLDER or the legacy PROFILER_FOLDER may keep the agent and its runtime data
  # in that one folder, so an agent installed there takes precedence over the one next to this script.
  configured_folder="${NC_DIAGNOSTIC_FOLDER:-${PROFILER_FOLDER}}"
  if [[ -n "${configured_folder}" ]] && { has_installed_agent "${configured_folder}" || ! has_installed_agent "${bootstrap_folder}"; }; then
    NC_DIAGNOSTIC_HOME="${configured_folder}"
  else
    NC_DIAGNOSTIC_HOME="${bootstrap_folder}"
  fi
  write_esc_log "NC_DIAGNOSTIC_HOME is not set by image. defaulting it to ${NC_DIAGNOSTIC_HOME}"
fi
# The path goes into a link and is used after a change of the working directory, so it has to be absolute
if absolute_home="$(cd "${NC_DIAGNOSTIC_HOME}" >/dev/null 2>&1 && pwd)"; then
  NC_DIAGNOSTIC_HOME="${absolute_home}"
fi
export NC_DIAGNOSTIC_HOME

if [[ -z "${NC_DIAGNOSTIC_FOLDER}" ]]; then
  if [[ -n "${PROFILER_FOLDER}" ]]; then
    write_esc_log "NC_DIAGNOSTIC_FOLDER is not set by image. defaulting it to legacy PROFILER_FOLDER value ${PROFILER_FOLDER}"
    NC_DIAGNOSTIC_FOLDER="${PROFILER_FOLDER}"
  elif ! [[ -d /app/ncdiag && -w /app/ncdiag ]]; then
    write_esc_log "NC_DIAGNOSTIC_FOLDER is not set by image, and /app/ncdiag is not a writable folder. defaulting it to NC_DIAGNOSTIC_HOME ${NC_DIAGNOSTIC_HOME}"
    NC_DIAGNOSTIC_FOLDER="${NC_DIAGNOSTIC_HOME}"
  else
    write_esc_log "NC_DIAGNOSTIC_FOLDER is not set by image. defaulting it to /app/ncdiag"
    NC_DIAGNOSTIC_FOLDER=/app/ncdiag
  fi
fi
if [[ "${NC_DIAGNOSTIC_FOLDER}" != "${NC_DIAGNOSTIC_HOME}" && ! "${NC_DIAGNOSTIC_FOLDER}" -ef "${NC_DIAGNOSTIC_HOME}" ]] \
  && [[ -f "${NC_DIAGNOSTIC_HOME}/diag-lib.sh" ]] \
  && ! grep -q NC_DIAGNOSTIC_HOME "${NC_DIAGNOSTIC_HOME}/diag-lib.sh" 2>/dev/null; then
  # diag-lib.sh released before NC_DIAGNOSTIC_HOME expects the agent in NC_DIAGNOSTIC_FOLDER
  write_esc_log "WARNING: ${NC_DIAGNOSTIC_HOME}/diag-lib.sh does not support a separate runtime folder. Using ${NC_DIAGNOSTIC_HOME} as NC_DIAGNOSTIC_FOLDER instead of ${NC_DIAGNOSTIC_FOLDER}"
  NC_DIAGNOSTIC_FOLDER="${NC_DIAGNOSTIC_HOME}"
fi
mkdir -p "${NC_DIAGNOSTIC_FOLDER}"
# The path goes into X_JAVA_ARGS and is used after a change of the working directory, so it has to be absolute
if absolute_folder="$(cd "${NC_DIAGNOSTIC_FOLDER}" >/dev/null 2>&1 && pwd)"; then
  NC_DIAGNOSTIC_FOLDER="${absolute_folder}"
fi
export NC_DIAGNOSTIC_FOLDER

# The runtime folder may be a volume that outlives a container restart. properties/ caches settings from consul, the
# config server, or ZooKeeper, and a setting removed there has to stop applying. pod.name is the name that the previous
# JVM reported to the collector. localdump/ stays: the agent prunes old dumps itself.
# After a dev mode update, properties/ and config/ hold what was fetched earlier in the same start, so they are kept in
# case the second fetch fails.
if [[ "${ALREADY_UPDATED}" != "UPDATED" ]] && ! rm -rf "${NC_DIAGNOSTIC_FOLDER}/properties" "${NC_DIAGNOSTIC_FOLDER}/pod.name" 2>/dev/null; then
  write_esc_log "WARNING: failed to remove properties/ and pod.name of the previous run from ${NC_DIAGNOSTIC_FOLDER}"
fi

config_copied=true
if [[ ! "${NC_DIAGNOSTIC_FOLDER}" -ef "${NC_DIAGNOSTIC_HOME}" ]]; then
  # The agent loads config/_config.xml and the files it includes, such as the .xml files under config/default/, and the
  # custom configuration below is written into config/default/. NC_DIAGNOSTIC_HOME may be read-only, so the agent gets a
  # copy of config/ in NC_DIAGNOSTIC_FOLDER, rebuilt on every start so it never keeps an earlier custom configuration.
  if [[ -d "${NC_DIAGNOSTIC_HOME}/config" ]]; then
    # rm fails on a file or a volume mounted under config/, which then stays next to the copied files
    if [[ "${ALREADY_UPDATED}" != "UPDATED" ]]; then
      rm -rf "${NC_DIAGNOSTIC_FOLDER}/config" 2>/dev/null || true
    fi
    # -L copies the target of a link, because a relative link out of config/ does not resolve from the copy
    { mkdir -p "${NC_DIAGNOSTIC_FOLDER}/config" && cp -RL "${NC_DIAGNOSTIC_HOME}/config/." "${NC_DIAGNOSTIC_FOLDER}/config/"; } || config_copied=false
    # cp keeps the modes of the image. A read-only folder would reject the custom configuration and the next rebuild
    chmod -R u+w "${NC_DIAGNOSTIC_FOLDER}/config" 2>/dev/null || true
    if [[ "${config_copied}" == "false" ]]; then
      write_esc_log "WARNING: failed to copy ${NC_DIAGNOSTIC_HOME}/config to ${NC_DIAGNOSTIC_FOLDER}/config. The agent reads its configuration from ${NC_DIAGNOSTIC_HOME}/config, and NC_DIAGNOSTIC_CUSTOM_CONFIG is not applied"
      rm -rf "${NC_DIAGNOSTIC_FOLDER}/config" 2>/dev/null || true
    fi
  fi
  # In dev mode the collector may serve an agent.jar released before NC_DIAGNOSTIC_HOME, which runs diagtools from
  # NC_DIAGNOSTIC_FOLDER. Only diagtools is linked: diag-lib.sh and lib/agent.jar mark the folder of an installed agent.
  if [[ -f "${NC_DIAGNOSTIC_HOME}/diagtools" ]] && [[ -L "${NC_DIAGNOSTIC_FOLDER}/diagtools" || ! -e "${NC_DIAGNOSTIC_FOLDER}/diagtools" ]]; then
    ln -sfn "${NC_DIAGNOSTIC_HOME}/diagtools" "${NC_DIAGNOSTIC_FOLDER}/diagtools" ||
      write_esc_log "WARNING: failed to link ${NC_DIAGNOSTIC_FOLDER}/diagtools to ${NC_DIAGNOSTIC_HOME}/diagtools"
  fi
fi

# shellcheck disable=SC1090,SC1091
. "${NC_DIAGNOSTIC_HOME}/diag-lib.sh"

if [ "true" = "${CONSUL_ENABLED}" ] || [ -n "${CONSUL_URL}" ] ; then
    config=consulCfg
elif [[ -n "${CONFIG_SERVER}" ]]; then
    config=serverCfg
elif [ "true" = "${ZOOKEEPER_ENABLED}" ]; then
    config=zkCfg
fi

if [[ -n "${NC_DIAGNOSTIC_CUSTOM_CONFIG}" ]]; then
  # The agent loads every *.xml in config/default/. Writing to a .tmp sibling and renaming it avoids leaving truncated
  # XML on failure, and rejecting a directory target prevents mv from moving the temp file inside it.
  custom_config="${NC_DIAGNOSTIC_FOLDER}/config/default/custom-config.xml"
  custom_config_tmp="${custom_config}.tmp"
  if ! { [[ ! -d "${custom_config}" ]] && printf '%s\n' "${NC_DIAGNOSTIC_CUSTOM_CONFIG}" > "${custom_config_tmp}" && mv -f "${custom_config_tmp}" "${custom_config}"; } 2>/dev/null; then
    rm -f "${custom_config_tmp}" 2>/dev/null || true
    write_esc_log "WARNING: failed to write ${custom_config}. NC_DIAGNOSTIC_CUSTOM_CONFIG is not applied"
  fi
elif [ -n "${config}" ] && [ "${NC_DIAGNOSTIC_MODE}" != "off" ] ; then
  "${NC_DIAGNOSTIC_HOME}"/diagtools "${config}" "${NC_DIAGNOSTIC_FOLDER}/properties" \
      esc.config \
      NC_DIAGNOSTIC_ESC_ENABLED \
      NC_DIAGNOSTIC_ESC_BUFFERS \
      NC_DIAGNOSTIC_GC_ENABLED \
      NC_DIAGNOSTIC_TOP_ENABLED \
      NC_DIAGNOSTIC_THREADDUMP_ENABLED \
      NC_DIAGNOSTIC_DUMPS_ENABLED \
      DIAGNOSTIC_CENTER_DUMPS_ENABLED \
      PV_DIAGNOSTIC_DUMPS_ENABLED \
      NC_DIAGNOSTIC_AGENT_SERVICE \
      NC_DIAGNOSTIC_MODE
fi

if [[ -z ${NC_DIAGNOSTIC_MODE} ]] ; then
  if [ "${PROFILER_ENABLED}" = "true" ] ; then
    export NC_DIAGNOSTIC_MODE="dev"
    write_esc_log "NC_DIAGNOSTIC_MODE variable is empty but legacy PROFILER_ENABLED is specified to be ${PROFILER_ENABLED}. Populating NC_DIAGNOSTIC_MODE with '${NC_DIAGNOSTIC_MODE}'"
  elif [ -n "${PROFILER_ENABLED}" ] ; then
    export NC_DIAGNOSTIC_MODE="off"
    write_esc_log "NC_DIAGNOSTIC_MODE variable is empty but legacy PROFILER_ENABLED is specified to be ${PROFILER_ENABLED}. Populating NC_DIAGNOSTIC_MODE with '${NC_DIAGNOSTIC_MODE}'"
  elif [[ -n ${NC_DIAGNOSTIC_MODE+set} ]] ; then
    # A Helm chart that renders the variable with no value overrides the image default of "off".
    export NC_DIAGNOSTIC_MODE="off"
    write_esc_log "NC_DIAGNOSTIC_MODE is set to an empty value and PROFILER_ENABLED is empty. Defaulting NC_DIAGNOSTIC_MODE to '${NC_DIAGNOSTIC_MODE}'"
  else
    export NC_DIAGNOSTIC_MODE="prod"
    write_esc_log "NC_DIAGNOSTIC_MODE and PROFILER_ENABLED variables are empty. Defaulting NC_DIAGNOSTIC_MODE to '${NC_DIAGNOSTIC_MODE}'"
  fi
fi

# this function added to support different patterns of kubernetes service urls
# Function to extract and transform the base service name from different types of urls
# Ex.
# 1. http://esc-collector-service:8080 or
#    http://esc-static-service:8080 or
#    esc-collector-service => esc-collector-service
# 2. esc-static-service.profiler.svc => esc-collector-service.profiler.svc
# 3. http://nc-diagnostic-agent.namespace:8080 => nc-diagnostic-agent.namespace
transform_service_name() {
  local service_url="$1"

  # Extract base service name, removing protocol, port, and namespace
  local base_service
  base_service=$(echo "$service_url" | sed -E 's@^https?://@@' | sed -E 's/:.*$//')

  # REMOTE_DUMP_HOST may contain either esc-static-service address or esc-collector-service address
  # Need to auto-detect both of them and use accordingly
  echo "${base_service//esc-static-service/esc-collector-service}"
}

if [ "dev" = "${NC_DIAGNOSTIC_MODE}" ] || [ "prod" = "${NC_DIAGNOSTIC_MODE}" ] ; then
  if [ -z "${NC_DIAGNOSTIC_AGENT_SERVICE}" ] ; then
    if [ -n "${REMOTE_DUMP_HOST}" ] ; then
      export NC_DIAGNOSTIC_AGENT_SERVICE="${REMOTE_DUMP_HOST}"
      write_esc_log "NC_DIAGNOSTIC_AGENT_SERVICE is empty. Populating it from legacy REMOTE_DUMP_HOST: '${NC_DIAGNOSTIC_AGENT_SERVICE}'"
    else
      export NC_DIAGNOSTIC_AGENT_SERVICE="nc-diagnostic-agent"
      write_esc_log "NC_DIAGNOSTIC_AGENT_SERVICE and REMOTE_DUMP_HOST are empty. Defaulting NC_DIAGNOSTIC_AGENT_SERVICE to '${NC_DIAGNOSTIC_AGENT_SERVICE}'"
    fi
  fi

  REMOTE_DUMP_HOST=$(transform_service_name "$NC_DIAGNOSTIC_AGENT_SERVICE")
  REMOTE_STATIC_HOST="${REMOTE_DUMP_HOST}"
  export REMOTE_STATIC_HOST
  export REMOTE_DUMP_HOST
fi

function enable_diag() {
  write_esc_log "Initializing diagnostic log to $(diagnostic_log)"
  write_esc_log "Diagnostic enabled: $(diagnostic_enabled)"

  apply_esc_configuration_to_X_JAVA_ARGS

  if diagnostic_enabled ; then
    "${NC_DIAGNOSTIC_HOME}"/diagtools schedule &
  fi
}

# Unpacks the archive $1 next to the installed agent and moves the files over it only once all of them are unpacked, so
# a failure to unpack leaves the installed agent as it was. A failed move can leave some of the files updated.
function install_agent_update() {
  local archive="$1"
  local staging
  staging="$(mktemp -d "${NC_DIAGNOSTIC_HOME}/.update.XXXXXX")" || return 1
  local result=0
  # shellcheck disable=SC2016
  if ! unzip -oq "${archive}" -d "${staging}" ; then
    write_esc_log "Failed to unpack the ESC agent update"
    result=1
  elif ! (
    cd "${staging}" && find . ! -type d -exec sh -c '
      for file; do
        mkdir -p "$0/$(dirname "$file")" && mv -f "$file" "$0/$file" || exit 1
      done' "${NC_DIAGNOSTIC_HOME}" {} +
  ); then
    write_esc_log "WARNING: failed to move the ESC agent update into ${NC_DIAGNOSTIC_HOME}. Some of its files may be updated"
    result=1
  fi
  rm -rf "${staging}"
  return "${result}"
}

if [ "dev" = "${NC_DIAGNOSTIC_MODE}" ] ; then
  if [ "${ALREADY_UPDATED}" = "UPDATED" ] ; then
    write_esc_log "Update for DEV diagnostic mode already performed. Proceeding with the bootstrap"
    enable_diag
  elif ! [[ -w "${NC_DIAGNOSTIC_HOME}" ]] ; then
    write_esc_log "Failed to update the ESC agent in ${NC_DIAGNOSTIC_HOME}: the folder is not writable. DEV mode needs a writable NC_DIAGNOSTIC_HOME. Agent will run with PROD profile."
    export NC_DIAGNOSTIC_MODE="prod"
  else
    write_esc_log "Updating ESC agent since DEV mode is specified"
    export DOWNLOAD_SUCCESSFUL=true
    download_file "/api/v1/diagnostic/agent/updates?forMD5=" "/tmp/installer.zip"
    if [ "${DOWNLOAD_SUCCESSFUL}" != "true" ] ; then
      write_esc_log "Failed to update ESC agent in DEV profile. Agent will run with PROD profile."
      export NC_DIAGNOSTIC_MODE="prod"
    elif install_agent_update /tmp/installer.zip ; then
      rm -f /tmp/installer.zip
      write_esc_log "ESC agent has been downloaded"
      updated_bootstrap="${NC_DIAGNOSTIC_HOME}/diag-bootstrap.sh"
      if ! [[ -f "${updated_bootstrap}" ]] ; then
        # The image keeps this script outside the agent folder
        updated_bootstrap="${BASH_SOURCE[0]}"
      fi
      # shellcheck disable=SC1090,SC1091
      . "${updated_bootstrap}" UPDATED
    else
      rm -f /tmp/installer.zip
      write_esc_log "Failed to install the ESC agent update into ${NC_DIAGNOSTIC_HOME}. Agent will run with PROD profile."
      export NC_DIAGNOSTIC_MODE="prod"
    fi
  fi
fi

if [ "prod" = "${NC_DIAGNOSTIC_MODE}" ] ; then
  write_esc_log "Initializing PROD diagnostic mode"
  enable_diag
else
  write_esc_log "NC_DIAGNOSTIC_MODE is ${NC_DIAGNOSTIC_MODE}. Skipping initialization of ESC agent"
fi
