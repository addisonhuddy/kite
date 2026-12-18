# bash completion for kite — source this file or drop it in
# /etc/bash_completion.d/ (or ~/.local/share/bash-completion/completions/).

_kite() {
    local cur prev cmd w sub i formats rest file value_prefix=""
    local -a words=()
    COMPREPLY=()
    cur="${COMP_WORDS[COMP_CWORD]}"
    prev="${COMP_WORDS[COMP_CWORD - 1]}"
    cmd=""
    sub=""

    # Rejoin fragments split on word breaks such as @, = and :.
    rest=${COMP_LINE:0:COMP_POINT}
    for ((i=0; i<COMP_CWORD; i++)); do
        w=${COMP_WORDS[i]}
        if ((i == 0)) || [[ $rest == [[:space:]]* ]]; then
            rest=${rest#"${rest%%[![:space:]]*}"}
            words+=("$w")
        else
            words[${#words[@]}-1]+=$w
        fi
        rest=${rest#"$w"}
    done
    for ((i=1; i<${#words[@]}; i++)); do
        w=${words[i]}
        case "$w" in
            -h | --help | -V | --version) continue ;;
            produce | p | consume | c | cluster | topic | group | update) cmd=$w ;;
        esac
        break
    done
    case "$cmd" in
        cluster | group | topic)
            for ((i++; i<${#words[@]}; i++)); do
                w=${words[i]}
                case "$w" in
                    --config | --format | -b | --bootstrap | -p | --partitions | -r | --replication-factor | -s | --set | --unset) ((i++)); continue ;;
                    -* | @*) continue ;;
                esac
                sub=$w
                break
            done
            ;;
    esac

    case "$cur" in
        --format=* | --config=*)
            prev=${cur%%=*}
            value_prefix=$prev=
            cur=${cur#*=}
            ;;
        *)
            if [[ $cur == = && $rest == = ]]; then
                case "$prev" in --format | --config) cur="" ;; esac
            elif [[ $prev == = && $rest != [[:space:]]* ]]; then
                case "${words[${#words[@]}-1]}" in
                    --format=) prev=--format ;;
                    --config=) prev=--config ;;
                esac
            fi
            ;;
    esac

    case "$prev" in
        --format)
            case "$cmd:$sub" in
                produce:* | p:*) formats="value tsv json csv" ;;
                consume:* | c:*) formats="value tsv json" ;;
                group:*) formats="tsv json" ;;
                topic: | topic:list | cluster:list) formats="json" ;;
                *) return ;;
            esac
            COMPREPLY=($(compgen -P "$value_prefix" -W "$formats" -- "$cur"))
            return
            ;;
        --config)
            while IFS= read -r file; do
                COMPREPLY+=("$file")
            done < <(compgen -P "$value_prefix" -f -- "$cur")
            return
            ;;
        -g | --group | -b | --bootstrap | -H | --key | --txn | --offset | --partition | -n | --max | -t | --idle | --set | --unset | -p | --partitions | -r | --replication-factor | -s)
            return
            ;;
    esac

    # @NAME picks a cluster from kite.yaml.
    if [[ -n $cmd && $cmd != cluster && $cmd != update && $cur == @* ]] && [ -f kite.yaml ]; then
        local names
        names=$(awk '/^clusters:/{f=1;next} f&&/^[^ ]/{f=0} f&&/^  [A-Za-z0-9_-]+:/{sub(/^  /,"@");sub(/:.*/,"");print}' kite.yaml | sort -u)
        COMPREPLY=($(compgen -W "$names" -- "$cur"))
        return
    fi

    local opts
    case "$cmd" in
        consume | c)
            opts="-b --bootstrap --config --format --json \
                -g --group -B --from-beginning --offset --partition -n --max -t --idle \
                -f --follow --read-uncommitted -q --quiet -v --verbose -h --help"
            ;;
        cluster)
            opts="--config -q --quiet -v --verbose -h --help"
            case "$sub" in
                "") opts="list set init $opts" ;;
                list) opts="--format --json $opts" ;;
                set)
                    if [[ $cur != -* && -f kite.yaml ]]; then
                        local names
                        names=$(awk '/^clusters:/{f=1;next} f&&/^[^ ]/{f=0} f&&/^  [A-Za-z0-9_-]+:/{sub(/^  /,"");sub(/:.*/,"");print}' kite.yaml | sort -u)
                        COMPREPLY=($(compgen -W "$names" -- "$cur"))
                        return
                    fi
                    ;;
            esac
            ;;
        produce | p)
            opts="-b --bootstrap --config --format --json -H --csv --key --txn \
                -q --quiet -v --verbose -h --help"
            ;;
        update)
            opts="-h --help"
            ;;
        group)
            opts="-b --bootstrap --config --format --json -q --quiet -v --verbose -h --help"
            if [ -z "$sub" ]; then
                opts="list describe --all -a $opts"
            elif [ "$sub" = list ]; then
                opts="--all -a $opts"
            fi
            ;;
        topic)
            case "$sub" in
                "") opts="list create delete update -a --all --format --json" ;;
                list) opts="-a --all --format --json" ;;
                create) opts="-p --partitions -r --replication-factor -s --set --if-not-exists" ;;
                delete) opts="-y --yes --if-exists" ;;
                update) opts="-p --partitions -s --set --unset" ;;
            esac
            opts="$opts -b --bootstrap --config -q --quiet -v --verbose -h --help"
            ;;
        *)
            opts="produce p consume c cluster topic group update \
                -V --version -h --help"
            ;;
    esac
    COMPREPLY=($(compgen -W "$opts" -- "$cur"))
}

complete -F _kite kite
