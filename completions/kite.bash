# bash completion for kite — source this file or drop it in
# /etc/bash_completion.d/ (or ~/.local/share/bash-completion/completions/).

_kite() {
    local cur prev cmd w sub
    local commands="produce p consume c cluster topic group update"
    cur="${COMP_WORDS[COMP_CWORD]}"
    prev="${COMP_WORDS[COMP_CWORD - 1]}"
    if (( COMP_CWORD > 1 )) && [ "${COMP_WORDS[1]}" = help ]; then
        COMPREPLY=()
        if (( COMP_CWORD == 2 )); then
            COMPREPLY=($(compgen -W "$commands" -- "$cur"))
        fi
        return
    fi
    cmd=""
    sub=""
    for w in "${COMP_WORDS[@]:1:COMP_CWORD-1}"; do
        case "$w" in
            produce | p | consume | c | cluster | topic | group | update) cmd=$w ;;
        esac
    done
    if [ "$cmd" = cluster ]; then
        for w in "${COMP_WORDS[@]:2:COMP_CWORD-2}"; do
            case "$w" in
                list | set | init) sub=$w ;;
            esac
        done
    fi
    if [ "$cmd" = group ]; then
        for w in "${COMP_WORDS[@]:2:COMP_CWORD-2}"; do
            case "$w" in list | describe) sub=$w ;; esac
        done
    fi
    if [ "$cmd" = topic ]; then
        for w in "${COMP_WORDS[@]:2:COMP_CWORD-2}"; do
            case "$w" in
                list | create | delete | update) sub=$w ;;
            esac
        done
    fi

    # @NAME picks a cluster from kite.yaml.
    if [[ $cur == @* ]] && [ -f kite.yaml ]; then
        local names
        names=$(awk '/^clusters:/{f=1;next} f&&/^[^ ]/{f=0} f&&/^  [A-Za-z0-9_-]+:/{sub(/^  /,"@");sub(/:.*/,"");print}' kite.yaml | sort -u)
        COMPREPLY=($(compgen -W "$names" -- "$cur"))
        return
    fi

    # kite cluster set NAME completes cluster names from kite.yaml.
    if [ "$cmd" = cluster ] && [ "$sub" = set ] && [ -f kite.yaml ]; then
        local names
        names=$(awk '/^clusters:/{f=1;next} f&&/^[^ ]/{f=0} f&&/^  [A-Za-z0-9_-]+:/{sub(/^  /,"");sub(/:.*/,"");print}' kite.yaml | sort -u)
        COMPREPLY=($(compgen -W "$names" -- "$cur"))
        return
    fi

    case "$prev" in
        --format)
            COMPREPLY=($(compgen -W "value tsv json csv" -- "$cur"))
            return
            ;;
        --config)
            COMPREPLY=($(compgen -f -- "$cur"))
            return
            ;;
        -g | --group | -b | --bootstrap | -H | --key | --txn | --offset | --partition | -n | --max | -t | --idle | --set | --unset | -p | --partitions | -r | --replication-factor | -s)
            return
            ;;
    esac

    local opts
    case "$cmd" in
        consume | c)
            opts="-b --bootstrap --config --format --json \
                -g --group -B --from-beginning --offset --partition -n --max -t --idle \
                -f --follow --read-uncommitted -q --quiet -v --verbose -h --help"
            ;;
        cluster)
            if [ -z "$sub" ]; then
                opts="list set init --config --json -q --quiet -v --verbose -h --help"
            else
                opts="--config --format --json -q --quiet -v --verbose -h --help"
            fi
            ;;
        produce | p)
            opts="-b --bootstrap --config --format --json -H --csv --key --txn \
                --require-existing -q --quiet -v --verbose -h --help"
            ;;
        update)
            opts="-h --help"
            ;;
        group)
            opts="-b --bootstrap --config --json -q --quiet -v --verbose -h --help"
            if [ -z "$sub" ]; then
                opts="list describe $opts"
            elif [ "$sub" = list ]; then
                opts="--all -a $opts"
            fi
            ;;
        topic)
            if [ -z "$sub" ]; then
                opts="list create delete update"
            else
                case "$sub" in
                    list) opts="-a --all --format --json" ;;
                    create) opts="-p --partitions -r --replication-factor -s --set --if-not-exists" ;;
                    delete) opts="-y --yes --if-exists" ;;
                    update) opts="-p --partitions -s --set --unset" ;;
                esac
                opts="$opts -b --bootstrap --config -q --quiet -v --verbose -h --help"
            fi
            ;;
        *)
            opts="$commands help -V --version -h --help"
            ;;
    esac
    COMPREPLY=($(compgen -W "$opts" -- "$cur"))
}

complete -F _kite kite
