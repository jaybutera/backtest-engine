#!/usr/bin/env bash
# Run a backtest and write the JSON report the visualizer reads.
#
# Usage:
#   scripts/backtest.sh [--from YYYY-MM-DD] [--to YYYY-MM-DD] [extra backtest args...]
#
# With no dates, the run covers the full range of whatever candle data is in
# data/. Anything this script doesn't recognize is forwarded to the binary
# untouched, so per-run flags (--warmup-days, --dataset, …) ride along.
#
# Environment:
#   BT_STRATEGIES_DIR  a tree of your own presets: <name>/*.toml, fill/ and
#                      datasets/ (default: config/strategy/private when it
#                      exists, else the examples in config/)
#   BT_STRATEGY     strategy preset, a path or a name under that tree
#                   (default: config/strategy/example.toml)
#   BT_FILL         fill lens preset, a path or a name under its fill/
#                   (default: config/fill/market_hybrid.toml)
#   BT_ASSETS       run only these assets (space-separated)
#   BT_TIMEFRAMES   higher timeframes to aggregate (space-separated)
#   BT_DATA_DIRS    candle dirs, searched in order (space-separated)
#   BT_JSON         report path (default: data/backtest_trades.json;
#                   set empty to skip writing one). The visualizer sets
#                   BT_BACKTEST_JSON, which wins.
#   BT_TRACE_DIR    write a decision trace here, for the replay page
#   BT_TRACE_TO     last traced day, inclusive (default: --to)
#   BT_TRACE_DETAIL basic|full
#   BT_TRACE_MAX_MB stop writing past this many MB
#   BT_TRACE_ASSET  trace only these assets (space-separated); all still run
#   BT_BIN          binary to run (default: $BACKTEST_BIN, else
#                   target/release/backtest, built on demand when absent)
#
# The three preset axes are independent by design: the same strategy graded
# through a pessimistic fill lens is one env var, not a fork.
#
# target/ is disposable: `cargo clean`, a disk sweep or a fresh clone all leave
# the default binary missing, and this script is run by tools (the trade-viz
# "run backtest" button) whose only channel for "go build it yourself" is a red
# error in someone else's UI. So a missing DEFAULT binary is built here rather
# than reported. An explicit BT_BIN is never built: naming a binary means you
# want that one, and silently compiling something else would hide the typo.
set -euo pipefail

REPO="$(cd "$(dirname "$0")/.." && pwd)"
cd "$REPO"

ROOT="${BT_STRATEGIES_DIR:-}"
if [[ -z "$ROOT" ]]; then
  ROOT="config/strategy"
  [[ ! -d "$ROOT/private" ]] || ROOT="$ROOT/private"
fi

# A path that exists is taken as it is; anything else is a name under one of
# the folders after it.
resolve() {
  local name="$1" dir
  shift
  if [[ ! -f "$name" ]]; then
    for dir in "$@"; do
      if [[ -f "$dir/$name" ]]; then echo "$dir/$name"; return; fi
    done
    echo "no such preset: $name (looked in $*)" >&2
    return 1
  fi
  echo "$name"
}
STRATEGY="$(resolve "${BT_STRATEGY:-config/strategy/example.toml}" "$ROOT")"
FILL="$(resolve "${BT_FILL:-config/fill/market_hybrid.toml}" "$ROOT/fill" "$ROOT/../fill" config/fill)"

DATE_ARGS=()
EXTRA=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --from) DATE_ARGS+=(--from "$2"); shift 2 ;;
    --to)   DATE_ARGS+=(--to   "$2"); shift 2 ;;
    *)      EXTRA+=("$1"); shift ;;
  esac
done

BIN="${BT_BIN:-${BACKTEST_BIN:-}}"
if [[ -n "$BIN" ]]; then
  [[ -x "$BIN" ]] || { echo "BT_BIN is not an executable: $BIN" >&2; exit 1; }
else
  BIN="target/release/backtest"
  if [[ ! -x "$BIN" ]]; then
    command -v cargo >/dev/null 2>&1 || {
      echo "binary missing: $BIN, and no cargo to build it — install Rust, or point BT_BIN at a built engine" >&2
      exit 1
    }
    # nice + a bounded job count so a build kicked off by a web request does
    # not take the machine away from whatever else is running; the flock keeps
    # two concurrent runs from fighting over the same target/ dir. flock is
    # util-linux and absent on macOS, so it is a wrapper when present and
    # skipped when not — cargo's own target lock still serializes the builds,
    # it just makes the loser wait silently instead of saying why.
    echo "binary missing: $BIN — building it (cargo build --release)" >&2
    LOCK=()
    if command -v flock >/dev/null 2>&1; then
      mkdir -p "$HOME/.cache"
      LOCK=(flock "$HOME/.cache/backtest-engine-build.lock")
    fi
    "${LOCK[@]+${LOCK[@]}}" nice -n 19 cargo build --release --jobs 4 --bin backtest >&2 || {
      echo "build failed — fix the build, or point BT_BIN at a working engine" >&2
      exit 1
    }
    [[ -x "$BIN" ]] || { echo "build reported success but $BIN is still missing" >&2; exit 1; }
  fi
fi

if [[ ${#DATE_ARGS[@]} -eq 0 ]]; then
  echo "Backtest: full data range (strategy: $STRATEGY | fill: $FILL)" >&2
else
  echo "Backtest: ${DATE_ARGS[*]} (strategy: $STRATEGY | fill: $FILL)" >&2
fi

# Always leave a JSON report behind, so the visualizer reflects whatever was
# last run without a separate export step. Set BT_JSON= (empty) to opt out.
REPORT="${BT_BACKTEST_JSON-${BT_JSON-data/backtest_trades.json}}"
REPORT_ARGS=()
if [[ -n "$REPORT" ]]; then
  mkdir -p "$(dirname "$REPORT")"
  REPORT_ARGS=(--json-sidecar "$REPORT")
fi

AXIS_ARGS=()
for a in ${BT_ASSETS:-}; do AXIS_ARGS+=(--asset "$a"); done
for t in ${BT_TIMEFRAMES:-}; do AXIS_ARGS+=(--timeframe "$t"); done
for d in ${BT_DATA_DIRS:-}; do [[ -d "$d" ]] && AXIS_ARGS+=(--data-dir "$d"); done
if [[ -n "${BT_TRACE_DIR:-}" ]]; then
  AXIS_ARGS+=(--trace "$BT_TRACE_DIR")
  [[ -n "${BT_TRACE_TO:-}" ]]     && AXIS_ARGS+=(--trace-to "$BT_TRACE_TO")
  [[ -n "${BT_TRACE_DETAIL:-}" ]] && AXIS_ARGS+=(--trace-detail "$BT_TRACE_DETAIL")
  [[ -n "${BT_TRACE_MAX_MB:-}" ]] && AXIS_ARGS+=(--trace-max-mb "$BT_TRACE_MAX_MB")
  for a in ${BT_TRACE_ASSET:-}; do AXIS_ARGS+=(--trace-asset "$a"); done
fi

# ${arr[@]+"${arr[@]}"} — expanding an empty array is an "unbound variable"
# error under `set -u` on bash 3.2; this guard is a no-op on newer bash.
exec "$BIN" replay --strategy "$STRATEGY" --fill "$FILL" \
  ${REPORT_ARGS[@]+"${REPORT_ARGS[@]}"} \
  ${AXIS_ARGS[@]+"${AXIS_ARGS[@]}"} \
  ${DATE_ARGS[@]+"${DATE_ARGS[@]}"} \
  ${EXTRA[@]+"${EXTRA[@]}"}
