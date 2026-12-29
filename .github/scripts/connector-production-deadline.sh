# Sourced by the upstream producer steps. A Bash wait can handle runner signals
# while the deadline wrapper owns and cleans up the isolated process group.
connector_phase_pid=
connector_phase_starting=false
connector_cancel_status=

cancel_connector_step() {
  connector_cancel_status=${connector_cancel_status:-$1}
  # The trap may run between the background launch and capture of $!.
  if [[ "$connector_phase_starting" == true ]]; then
    return
  fi
  trap '' INT TERM
  if [[ -n "$connector_phase_pid" ]]; then
    # TERM reliably reaches a background wrapper even if it inherited ignored INT.
    kill -TERM "$connector_phase_pid" 2>/dev/null || true
    wait "$connector_phase_pid" || true
  fi
  exit "$connector_cancel_status"
}

trap 'cancel_connector_step 130' INT
trap 'cancel_connector_step 143' TERM

run_connector_phase() {
  local status=0
  connector_phase_starting=true
  python3 -B "$RUNNER_TEMP/connector-production-deadline.py" "$@" &
  connector_phase_pid=$!
  connector_phase_starting=false
  if [[ -n "$connector_cancel_status" ]]; then
    cancel_connector_step "$connector_cancel_status"
  fi
  wait "$connector_phase_pid" || status=$?
  connector_phase_pid=
  return "$status"
}
