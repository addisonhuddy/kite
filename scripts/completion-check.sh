#!/usr/bin/env bash
# Install the shell completions exactly as the README "Shell completions"
# section says, into a throwaway HOME, and assert that each shell actually
# completes kite options. Shells that are not installed are skipped.
#
#   scripts/completion-check.sh
set -euo pipefail
cd "$(dirname "$0")/.."
ROOT=$PWD

TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT

# A `kite` on PATH so fish's `complete -C` treats the command as real.
mkdir -p "$TMP/bin"
if [ -x zig-out/bin/kite ]; then
    ln -s "$ROOT/zig-out/bin/kite" "$TMP/bin/kite"
else
    printf '#!/bin/sh\nexit 0\n' >"$TMP/bin/kite"
    chmod +x "$TMP/bin/kite"
fi
export PATH="$TMP/bin:$PATH"
# A kite.yaml in the cwd, so @NAME completes cluster names.
mkdir -p "$TMP/work"
printf 'clusters:\n  local-a:\n    bootstrap.servers: a:1\n  local-b:\n    bootstrap.servers: b:1\n' >"$TMP/work/kite.yaml"
printf 'clusters:\n  local-alt:\n    bootstrap.servers: alt:1\n' >"$TMP/alternate.yaml"
printf 'clusters:\n  local-team:\n    bootstrap.servers: team:1\n' >"$TMP/team blue.yaml"
cd "$TMP/work"

status=0
fail() {
    echo "FAIL $1" >&2
    status=1
}
expect() { # expect NAME OUTPUT NEEDLE...
    local name=$1 out=$2 needle
    shift 2
    for needle in "$@"; do
        if ! grep -qxF -- "$needle" <<<"$out"; then
            echo "--- $name completions:" >&2
            echo "$out" >&2
            fail "$name: missing '$needle'"
            return
        fi
    done
    echo "PASS $name"
}

expect_help_targets() {
    local name=$1 out=$2
    if ! diff -u <(printf '%s\n' c cluster consume group p peek produce replay tail topic update) \
        <(LC_ALL=C sort -u <<<"$out"); then
        fail "$name: wrong help targets"
        return
    fi
    echo "PASS $name help targets"
}

expect_no_help_tail() {
    local name=$1 out=$2
    if [ -n "$out" ]; then
        printf '%s\n' "$out" >&2
        fail "$name: unexpected completions after help target"
        return
    fi
    echo "PASS $name no completions after help target"
}

cases=(
    'kite -V |'
    'kite -V c|'
    'kite --version |'
    'kite --version c|'
    'kite topic |create delete list update'
    'kite topic update --|--bootstrap --config --error-format --help --partitions --quiet --set --timeout --unset --verbose'
    'kite topic update list --|--bootstrap --config --error-format --help --partitions --quiet --set --timeout --unset --verbose'
    'kite topic --config list update --part|--partitions'
    'kite topic list --|--all --bootstrap --config --error-format --format --help --quiet --timeout --verbose'
    'kite topic list --format |json'
    'kite consume --error-format |json text'
    'kite consume --format |json tsv value'
    'kite peek --offset |end start'
    'kite replay --format |json tsv value'
    'kite tail --offset s|start'
    'kite tail --heat|--heatstrip'
    'kite peek --heat|--heatstrip'
    'kite replay --heat|--heatstrip'
    'kite consume --heat|--heatstrip'
    'kite produce --heat|--heatstrip'
    'kite c --format |json tsv value'
    'kite produce --format |csv json tsv value'
    'kite group list --|--all --bootstrap --config --error-format --format --help --quiet --timeout --verbose'
    'kite group list --format |json tsv'
    'kite group describe --format |json tsv'
    'kite cluster |init list set'
    'kite cluster list --|--config --error-format --format --help --quiet --timeout --verbose'
    'kite cluster list --format |json'
    'kite cluster set --|--config --error-format --help --quiet --timeout --verbose'
    'kite cluster set local-|local-a local-b'
    'kite cluster init --|--config --confluent --error-format --help --quiet --timeout --verbose'
)
lines=()
for test_case in "${cases[@]}"; do
    lines+=("${test_case%%|*}")
done
equals_option_cases=(
    'kite tail --offset=s|start'
    'kite consume --format=|json tsv value'
    'kite consume --format=js|json'
    'kite produce --format=|csv json tsv value'
    'kite topic list --format=|json'
    'kite cluster list --format=|json'
    'kite group list --format=|json tsv'
    'kite topic update --config=|kite.yaml'
    'kite topic update --config=ki|kite.yaml'
    'kite topic update --config ki|kite.yaml'
)
target_config_cases=(
    'kite topic list --config ../alternate.yaml @lo|@local-alt'
    'kite topic list --config=../alternate.yaml @lo|@local-alt'
    'kite cluster --config ../alternate.yaml set lo|local-alt'
    'kite cluster set --config=../alternate.yaml lo|local-alt'
)

check_cases() {
    local shell=$1 out=$2 i=0 line candidates= actual want
    shift 2
    local test_cases=("$@")
    while IFS= read -r line; do
        if [ "$line" != '>>' ]; then
            candidates+="$line"$'\n'
            continue
        fi
        if [ "$i" -ge "${#test_cases[@]}" ]; then
            fail "$shell: excess completion results"
            return
        fi
        actual=$(printf '%s' "$candidates" | sed '/^$/d' | LC_ALL=C sort -u)
        case "${test_cases[i]%%|*}" in
            'kite topic ' | 'kite cluster ') actual=$(sed '/^[-@]/d' <<<"$actual") ;;
            *' --config='*) actual=$(sed '/^--config$/d' <<<"$actual") ;;
        esac
        want=$(printf '%s\n' ${test_cases[i]#*|})
        if [ "$actual" = "$want" ]; then
            echo "PASS $shell: ${test_cases[i]%%|*}"
        else
            fail "$shell: ${test_cases[i]%%|*} (expected: ${want//$'\n'/ }; got: ${actual//$'\n'/ })"
        fi
        candidates=
        i=$((i + 1))
    done <<<"$out"
    [ "$i" -eq "${#test_cases[@]}" ] || fail "$shell: tested $i of ${#test_cases[@]} cases"
}

# ---------------------------------------------------------------- bash
if command -v bash >/dev/null; then
    H="$TMP/bash-home"
    mkdir -p "$H"
    (
        export HOME=$H
        mkdir -p ~/.local/share/bash-completion/completions
        cp "$ROOT/completions/kite.bash" ~/.local/share/bash-completion/completions/kite
    )
    out=$(HOME=$H bash --noprofile --norc -c '
        source ~/.local/share/bash-completion/completions/kite
        complete -p kite >/dev/null || exit 1
        COMP_WORDS=(kite tail --off); COMP_CWORD=2; COMP_LINE="kite tail --off"; COMP_POINT=${#COMP_LINE}
        _kite && printf "%s\n" "${COMPREPLY[@]}"
        COMP_WORDS=(kite consume --gr); COMP_CWORD=2; COMP_LINE="kite consume --gr"; COMP_POINT=${#COMP_LINE}
        _kite && printf "%s\n" "${COMPREPLY[@]}"
        COMP_WORDS=(kite consume --read); COMP_CWORD=2; COMP_LINE="kite consume --read"; COMP_POINT=${#COMP_LINE}
        _kite && printf "%s\n" "${COMPREPLY[@]}"
        COMP_WORDS=(kite produce --for); COMP_CWORD=2; COMP_LINE="kite produce --for"; COMP_POINT=${#COMP_LINE}
        _kite && printf "%s\n" "${COMPREPLY[@]}"
        COMP_WORDS=(kite produce --tx); COMP_CWORD=2; COMP_LINE="kite produce --tx"; COMP_POINT=${#COMP_LINE}
        _kite && printf "%s\n" "${COMPREPLY[@]}"
        COMP_WORDS=(kite produce --cre); COMP_CWORD=2; COMP_LINE="kite produce --cre"; COMP_POINT=${#COMP_LINE}
        _kite && printf "%s\n" "${COMPREPLY[@]}"
        COMP_WORDS=(kite produce --req); COMP_CWORD=2; COMP_LINE="kite produce --req"; COMP_POINT=${#COMP_LINE}
        _kite && printf "%s\n" "${COMPREPLY[@]}"
        COMP_WORDS=(kite con); COMP_CWORD=1; COMP_LINE="kite con"; COMP_POINT=${#COMP_LINE}
        _kite && printf "%s\n" "${COMPREPLY[@]}"
        COMP_WORDS=(kite produce @local); COMP_CWORD=2; COMP_LINE="kite produce @local"; COMP_POINT=${#COMP_LINE}
        _kite && printf "%s\n" "${COMPREPLY[@]}"
        COMP_WORDS=(kite clu); COMP_CWORD=1; COMP_LINE="kite clu"; COMP_POINT=${#COMP_LINE}
        _kite && printf "%s\n" "${COMPREPLY[@]}"
        COMP_WORDS=(kite cluster s); COMP_CWORD=2; COMP_LINE="kite cluster s"; COMP_POINT=${#COMP_LINE}
        _kite && printf "%s\n" "${COMPREPLY[@]}"
        COMP_WORDS=(kite cluster i); COMP_CWORD=2; COMP_LINE="kite cluster i"; COMP_POINT=${#COMP_LINE}
        _kite && printf "%s\n" "${COMPREPLY[@]}"
        COMP_WORDS=(kite cluster init --confl); COMP_CWORD=3; COMP_LINE="kite cluster init --confl"; COMP_POINT=${#COMP_LINE}
        _kite && printf "%s\n" "${COMPREPLY[@]}"
        COMP_WORDS=(kite topic create --part); COMP_CWORD=3; COMP_LINE="kite topic create --part"; COMP_POINT=${#COMP_LINE}
        _kite && printf "%s\n" "${COMPREPLY[@]}"
        COMP_WORDS=(kite top); COMP_CWORD=1; COMP_LINE="kite top"; COMP_POINT=${#COMP_LINE}
        _kite && printf "%s\n" "${COMPREPLY[@]}"
        COMP_WORDS=(kite hel); COMP_CWORD=1; COMP_LINE="kite hel"; COMP_POINT=${#COMP_LINE}
        _kite && printf "%s\n" "${COMPREPLY[@]}"
        COMP_WORDS=(kite help ""); COMP_CWORD=2; COMP_LINE="kite help "; COMP_POINT=${#COMP_LINE}
        _kite && printf "%s\n" "${COMPREPLY[@]}" >"$1"
    ' _ "$TMP/bash-help-targets") || fail "bash: completion script did not load"
    expect bash "$out" --offset --group --read-uncommitted --format --txn --create --require-existing consume @local-b cluster set init --confluent --partitions topic help
    expect_help_targets bash "$(cat "$TMP/bash-help-targets")"
    for help_flag in -h --help; do
        out=$(HOME=$H bash --noprofile --norc -c '
            source ~/.local/share/bash-completion/completions/kite
            COMP_WORDS=(kite "$1" ""); COMP_CWORD=2; COMP_LINE="kite $1 "; COMP_POINT=${#COMP_LINE}
            _kite && printf "%s\n" "${COMPREPLY[@]}"
        ' _ "$help_flag")
        expect_help_targets "bash $help_flag" "$out"
    done
    out=$(HOME=$H bash --noprofile --norc -c '
        source ~/.local/share/bash-completion/completions/kite
        for COMP_LINE; do
            read -ra COMP_WORDS <<<"$COMP_LINE"
            [[ $COMP_LINE != *" " ]] || COMP_WORDS+=("")
            COMP_CWORD=$((${#COMP_WORDS[@]} - 1))
            COMP_POINT=${#COMP_LINE}
            _kite
            printf "%s\n" "${COMPREPLY[@]}" ">>"
        done
    ' bash "${lines[@]}") || fail "bash: could not run regression cases"
    check_cases bash "$out" "${cases[@]}"

    # Let Readline split the input at word breaks instead of setting COMP_WORDS.
    bash_cases=(
        'kite topic @prod create --part|--partitions'
        'kite topic --config=prod create --part|--partitions'
        'kite topic --bootstrap broker:9092 create --part|--partitions'
        'kite topic -b localhost:9092 update --part|--partitions'
        'kite topic --config=example.yaml update --part|--partitions'
        "${equals_option_cases[@]}"
        "${target_config_cases[@]}"
        'kite topic list --config=../team\ blue.yaml @lo|@local-team'
        'kite topic list --config ../team\ blue.yaml @lo|@local-team'
    )
    insertion_line='kite topic delete --yes --config=../alternate.yaml'
    raw=$(
        {
            printf '%s\n' 'source ~/.local/share/bash-completion/completions/kite
                _kite_probe() { _kite; printf "\n<<\n"; printf "%s\n" "${COMPREPLY[@]}"; printf ">>\n"; }
                kite() { printf "INSERTED kite"; printf " %q" "$@"; printf "\n"; }
                complete -F _kite_probe kite'
            for test_case in "${bash_cases[@]}"; do
                printf '%s\t\025\n' "${test_case%%|*}"
            done
            printf '%s @lo\t\n' "$insertion_line"
            printf '%s\n' 'complete -F _kite kite'
            printf '%s\t\n' 'kite topic list --config=../team'
            printf '%s\n' 'cd ..'
            printf '%s\t\n' 'kite topic list --config $PWD/team' 'kite topic list --config=${PWD}/team'
            printf '%s\n' 'name=$PWD'
            printf '%s\t\n' 'kite topic update --config $name/team' 'kite topic update --config=${name}/team'
            printf '%s\n' 'HOME=$PWD'
            printf '%s\t\n' 'kite topic create --config ~/team' 'kite topic create --config=~/team'
            printf 'exit\n'
        } | HOME=$H INPUTRC=/dev/null TERM=dumb bash --noprofile --norc -i 2>"$TMP/bash-transcript"
    ) || fail "bash: could not run Readline cases"
    out=$(awk '/^<</ { active=1; next } /^>>/ && active { print ">>"; active=0; next } active' <<<"$raw")
    expect 'bash: Readline inserts @NAME' "$(sed -n 's/^INSERTED //p' <<<"$raw")" "$insertion_line @local-alt"
    expect 'bash: Readline escapes spaces in --config=' "$(sed -n 's/^INSERTED //p' <<<"$raw")" 'kite topic list --config=../team\ blue.yaml'
    expect 'bash: Readline expands config directory variables' "$(sed -n 's/^INSERTED //p' <<<"$raw")" \
        "kite topic list --config $TMP/team\\ blue.yaml" "kite topic list --config=$TMP/team\\ blue.yaml"
    expect 'bash: Readline expands lowercase config directory variables' "$(sed -n 's/^INSERTED //p' <<<"$raw")" \
        "kite topic update --config $TMP/team\\ blue.yaml" "kite topic update --config=$TMP/team\\ blue.yaml"
    expect 'bash: Readline resolves home-relative config filenames' "$(sed -n 's/^INSERTED //p' <<<"$raw")" \
        "kite topic create --config $TMP/team\\ blue.yaml" "kite topic create --config=$TMP/team\\ blue.yaml"
    check_cases bash "$out" "${bash_cases[@]}" "$insertion_line @lo|@local-alt"
else
    echo "SKIP bash"
fi

# ---------------------------------------------------------------- zsh
if command -v zsh >/dev/null; then
    H="$TMP/zsh-home"
    mkdir -p "$H"
    (
        export HOME=$H
        mkdir -p ~/.zfunc
        cp "$ROOT/completions/kite.zsh" ~/.zfunc/_kite
        cat >>~/.zshrc <<'EOF'
fpath=(~/.zfunc $fpath)
autoload -Uz compinit && compinit
EOF
    )
    # Drive the real completion system: an interactive zsh under zpty, with a
    # widget that runs _main_complete and prints every candidate compadd saw.
    cat >"$TMP/zsh-driver.zsh" <<'EOF'
zmodload zsh/zpty
zmodload zsh/datetime
typeset -g buf=""
# Read the pty until $buf matches PATTERN (or 10s pass); everything read is
# echoed to stderr so a failure leaves a transcript.
waitfor() {
    local deadline=$((EPOCHREALTIME + 10)) chunk
    while (( EPOCHREALTIME < deadline )); do
        if zpty -r -t kite_zsh chunk; then
            buf+=$chunk
            print -rn -- "$chunk" >&2
            [[ $buf == ${~1} ]] && return 0
            # compaudit found group-writable system fpath dirs (CI runners
            # have them) and asks whether to continue: answer y. That is a
            # property of the machine, not of the README instructions.
            if [[ $buf == *'abort compinit [n]? ' ]]; then
                zpty -w -n kite_zsh y
                buf=""
            fi
        else
            sleep 0.05
        fi
    done
    print -r -- "TIMEOUT waiting for $1" >&2
    return 1
}
zpty -b kite_zsh zsh -i
# Let .zshrc (and any compaudit prompt) finish before typing.
waitfor '*[%$#] *' || exit 1
zpty -w kite_zsh 'PROMPT=""; RPROMPT=""; setopt no_beep; zstyle ":completion:*" completer _complete
__cands=()
compadd() { local -a __r; builtin compadd -O __r "$@"; __cands+=($__r) }
__comptest() { __cands=(); _main_complete; print -rl -- "<<" $__cands ">>" }
zle -C __comptest complete-word __comptest
bindkey "^I" __comptest
print READY'
waitfor '*READY*' || exit 1
for line in "$@"; do
    buf=""
    zpty -w -n kite_zsh "$line"$'\t'
    waitfor '*>>*' || exit 1
    print -r -- "$buf"
    zpty -w kite_zsh $'\x15' # ^U: clear the line for the next case
done
zpty -w kite_zsh 'exit'
EOF
    zsh_candidates() {
        tr -d '\r' | sed -n '/<</,/>>/p' | sed 's/.*<<//; s/>>.*//' | tr -d ' ' | grep -v '^$'
    }
    raw=$(HOME=$H TERM=dumb timeout 60s zsh -f "$TMP/zsh-driver.zsh" 'kite tail --off' 'kite consume --gr' 'kite consume --read' 'kite produce --for' 'kite produce --tx' 'kite produce --cre' 'kite produce --req' 'kite con' 'kite clu' 'kite hel' 2>"$TMP/zsh-transcript") || true
    out=$(zsh_candidates <<<"$raw") || true
    [ -n "$out" ] || { echo "--- zsh transcript:" >&2; cat -v "$TMP/zsh-transcript" >&2; echo >&2; }
    expect zsh "$out" --offset --group --read-uncommitted --format --txn --create --require-existing consume cluster help
    raw=$(HOME=$H TERM=dumb timeout 60s zsh -f "$TMP/zsh-driver.zsh" 'kite help ' 2>"$TMP/zsh-help-transcript") || {
        cat -v "$TMP/zsh-help-transcript" >&2
        fail "zsh: help target completion did not finish"
    }
    out=$(zsh_candidates <<<"$raw") || true
    expect_help_targets zsh "$out"
    for help_flag in -h --help; do
        raw=$(HOME=$H TERM=dumb timeout 60s zsh -f "$TMP/zsh-driver.zsh" "kite $help_flag " 2>"$TMP/zsh-help-transcript") || {
            cat -v "$TMP/zsh-help-transcript" >&2
            fail "zsh: $help_flag target completion did not finish"
        }
        out=$(zsh_candidates <<<"$raw") || true
        expect_help_targets "zsh $help_flag" "$out"
    done
    raw=$(HOME=$H TERM=dumb timeout 60s zsh -f "$TMP/zsh-driver.zsh" 'kite help group ' 'kite help group --' 2>"$TMP/zsh-help-tail-transcript") || {
        cat -v "$TMP/zsh-help-tail-transcript" >&2
        fail "zsh: completion after help target did not finish"
    }
    out=$(zsh_candidates <<<"$raw") || true
    expect_no_help_tail zsh "$out"
    zsh_cases=(
        'kite group --format json @lo|@local-a @local-b'
        'kite group --format json d|describe'
        'kite topic @lo|@local-a @local-b'
        'kite topic @local-a upd|update'
        'kite topic list @lo|@local-a @local-b'
        'kite topic create @lo|@local-a @local-b'
        'kite topic delete @lo|@local-a @local-b'
        'kite topic update example @lo|@local-a @local-b'
        'kite topic create example --set cleanup.policy=compact --se|--set'
        'kite topic update example --set cleanup.policy=compact -s|-s'
        'kite topic update example -s cleanup.policy=compact --se|--set'
        'kite topic update example --unset cleanup.policy --uns|--unset'
        "${equals_option_cases[@]}"
        "${target_config_cases[@]}"
    )
    zsh_lines=("${lines[@]}")
    for test_case in "${zsh_cases[@]}"; do
        zsh_lines+=("${test_case%%|*}")
    done
    if raw=$(HOME=$H TERM=dumb timeout 60s zsh -f "$TMP/zsh-driver.zsh" "${zsh_lines[@]}" 2>"$TMP/zsh-transcript"); then
        out=$(tr -d '\r' <<<"$raw" | awk '/<</ { active=1; next } />>/ && active { print ">>"; active=0; next } active')
        check_cases zsh "$out" "${cases[@]}" "${zsh_cases[@]}"
    else
        cat -v "$TMP/zsh-transcript" >&2
        fail "zsh: could not run regression cases"
    fi
else
    echo "SKIP zsh"
fi

# ---------------------------------------------------------------- fish
if command -v fish >/dev/null; then
    H="$TMP/fish-home"
    mkdir -p "$H"
    HOME=$H XDG_CONFIG_HOME= fish -c '
        set -q __fish_config_dir; or set __fish_config_dir ~/.config/fish
        mkdir -p $__fish_config_dir/completions
        cp '"$ROOT"'/completions/kite.fish $__fish_config_dir/completions/'
    out=$(HOME=$H XDG_CONFIG_HOME= fish -c 'complete -C "kite tail --off"; complete -C "kite consume --gr"; complete -C "kite consume --read"; complete -C "kite produce --for"; complete -C "kite produce --tx"; complete -C "kite produce --cre"; complete -C "kite produce --req"; complete -C "kite con"; complete -C "kite clu"; complete -C "kite hel"' | cut -f1)
    expect fish "$out" --offset --group --read-uncommitted --format --txn --create --require-existing consume cluster help
    out=$(HOME=$H XDG_CONFIG_HOME= fish -c 'complete -C "kite help "' | cut -f1)
    expect_help_targets fish "$out"
    for help_flag in -h --help; do
        out=$(HOME=$H XDG_CONFIG_HOME= fish -c 'complete -C "kite $argv[1] "' -- "$help_flag" | cut -f1)
        expect_help_targets "fish $help_flag" "$out"
    done
    out=$(HOME=$H XDG_CONFIG_HOME= fish -c 'complete -C "kite help group "; complete -C "kite help group --"')
    expect_no_help_tail fish "$out"
    fish_lines=("${lines[@]}")
    for test_case in "${target_config_cases[@]}"; do
        fish_lines+=("${test_case%%|*}")
    done
    out=$(HOME=$H XDG_CONFIG_HOME= fish -c '
        for line in $argv
            complete -C "$line" | cut -f1
            echo ">>"
        end
    ' "${fish_lines[@]}") || fail "fish: could not run regression cases"
    check_cases fish "$out" "${cases[@]}" "${target_config_cases[@]}"
else
    echo "SKIP fish"
fi

exit $status
