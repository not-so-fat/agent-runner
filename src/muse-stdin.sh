# Muse exec requires a regular --prompt-file and rejects /dev/stdin.
# Keep it private in the job's scratch directory for the life of the CLI.
set -eu
umask 077
prompt=$(mktemp "${TMPDIR:-/tmp}/muse-prompt.XXXXXXXX")
trap 'rm -f "$prompt"' EXIT
trap 'exit 143' TERM
trap 'exit 130' INT
cat > "$prompt"
"$@" --prompt-file "$prompt"
