# bash completion for kite — source this file or drop it in
# /etc/bash_completion.d/ (or ~/.local/share/bash-completion/completions/).

_kite_cluster_names() {
    case "$1" in
        *.[yY][aA][mM][lL] | *.[yY][mM][lL])
            if [ -f "$1" ]; then
                awk -v prefix="$2" '/^clusters:/{f=1;next} f&&/^[^ ]/{f=0} f&&/^  [A-Za-z0-9_-]+:/{sub(/^  /,prefix);sub(/:.*/,"");print}' <"$1" | sort -u
            fi
            ;;
    esac
}

_kite() {
    local cur prev cmd w sub i formats rest file value_prefix="" config_path=kite.yaml
    local -a words=()
    local commands="produce p consume c tail peek replay cluster topic group update"
    COMPREPLY=()
    cur="${COMP_WORDS[COMP_CWORD]}"
    prev="${COMP_WORDS[COMP_CWORD - 1]}"
    if (( COMP_CWORD > 1 )); then
        case "${COMP_WORDS[1]}" in
            -V | --version) return ;;
            help | -h | --help)
                if (( COMP_CWORD == 2 )); then
                    COMPREPLY=($(compgen -W "$commands" -- "$cur"))
                fi
                return
                ;;
        esac
    fi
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
            -h | --help) continue ;;
            produce | p | consume | c | tail | peek | replay | cluster | topic | group | update) cmd=$w ;;
        esac
        break
    done
    for ((i++; i<${#words[@]}; i++)); do
        w=${words[i]}
        case "$w" in
            --config) ((i++)); config_path=${words[i]-} ;;
            --config=*) config_path=${w#*=} ;;
            --format | --error-format | --timeout | -b | --bootstrap | -p | --partitions | -r | --replication-factor | -s | --set | --unset | -g | --group | --group-protocol | --group-instance-id | --regex | -H | --key | --txn | -o | --offset | --partition | -n | --max | -t | --idle) ((i++)) ;;
            -* | @*) ;;
            *) if [[ -z $sub ]]; then sub=$w; fi ;;
        esac
    done
    case "$config_path" in
        \'*\' | \"*\") config_path=${config_path:1:${#config_path}-2} ;;
        *\\*)
            local path=$config_path
            config_path=
            while [[ $path == *\\* ]]; do
                config_path+=${path%%\\*}
                path=${path#*\\}
                config_path+=${path:0:1}
                path=${path:1}
            done
            config_path+=$path
            ;;
    esac

    case "$cur" in
        --format=* | --error-format=* | --config=* | --offset=* | --group-protocol=*)
            prev=${cur%%=*}
            if [[ $COMP_WORDBREAKS != *=* ]]; then
                value_prefix=$prev=
            fi
            cur=${cur#*=}
            ;;
        *)
            if [[ $cur == = && $rest == = ]]; then
                case "$prev" in --format | --error-format | --config | --offset | --group-protocol) cur="" ;; esac
            elif [[ $prev == = && $rest != [[:space:]]* ]]; then
                case "${words[${#words[@]}-1]}" in
                    --format=) prev=--format ;;
                    --error-format=) prev=--error-format ;;
                    --config=) prev=--config ;;
                    --offset=) prev=--offset ;;
                    --group-protocol=) prev=--group-protocol ;;
                esac
            fi
            ;;
    esac

    case "$prev" in
        --group-protocol)
            case "$cmd" in consume | c | tail | peek | replay)
                COMPREPLY=($(compgen -P "$value_prefix" -W 'consumer classic' -- "$cur")) ;;
            esac
            return
            ;;
        -o | --offset)
            COMPREPLY=($(compgen -P "$value_prefix" -W 'start end' -- "$cur"))
            return
            ;;
        --error-format)
            COMPREPLY=($(compgen -P "$value_prefix" -W 'text json' -- "$cur"))
            return
            ;;
        --format)
            case "$cmd:$sub" in
                produce:* | p:*) formats="value tsv json csv" ;;
                consume:* | c:* | tail:* | peek:* | replay:*) formats="value tsv json" ;;
                group:*) formats="tsv json" ;;
                topic: | topic:list | cluster:list) formats="json" ;;
                *) return ;;
            esac
            COMPREPLY=($(compgen -P "$value_prefix" -W "$formats" -- "$cur"))
            return
            ;;
        --config)
            local config_var_pattern='^\$([a-zA-Z_][a-zA-Z_0-9]*)(/.*)$'
            local config_braced_pattern='^\$\{([a-zA-Z_][a-zA-Z_0-9]*)\}(/.*)$'
            if [[ $cur == '~/'* && -n ${HOME-} ]]; then
                cur=$HOME/${cur:2}
            elif [[ $cur =~ $config_var_pattern || $cur =~ $config_braced_pattern ]]; then
                if [[ ${!BASH_REMATCH[1]+set} ]]; then
                    cur=${!BASH_REMATCH[1]}${BASH_REMATCH[2]}
                fi
            fi
            local quote_config=0
            if ! compopt -o filenames 2>/dev/null; then
                quote_config=1
            fi
            while IFS= read -r file; do
                if ((quote_config)); then
                    printf -v file '%q' "$file"
                fi
                COMPREPLY+=("$file")
            done < <(compgen -P "$value_prefix" -f -- "$cur")
            return
            ;;
        -g | --group | --group-instance-id | --regex | -b | --bootstrap | --timeout | -H | --key | --txn | --partition | -n | --max | -t | --idle | --set | --unset | -p | --partitions | -r | --replication-factor | -s)
            return
            ;;
    esac

    if [[ -n $cmd && $cmd != cluster && $cmd != update ]]; then
        if [[ $rest != [[:space:]]* && ${words[${#words[@]}-1]} == @ ]]; then
            cur=@$cur
        fi
        if [[ $cur == @* ]]; then
            COMPREPLY=($(compgen -W "$(_kite_cluster_names "$config_path" @)" -- "$cur"))
            return
        fi
    fi

    local opts
    case "$cmd" in
        consume | c | tail | peek | replay)
            opts="-b --bootstrap --config --format --error-format --timeout \
                -g --group --group-protocol --group-instance-id --regex -o --offset --partition -n --max --idle \
                -f --follow --read-uncommitted --heatstrip -q --quiet -v --verbose -h --help"
            ;;
        cluster)
            opts="--config --error-format --timeout -q --quiet -v --verbose -h --help"
            case "$sub" in
                "") opts="list set init $opts" ;;
                list) opts="--format $opts" ;;
                init) opts="--confluent $opts" ;;
                set)
                    if [[ $cur != -* ]]; then
                        COMPREPLY=($(compgen -W "$(_kite_cluster_names "$config_path" "")" -- "$cur"))
                        return
                    fi
                    ;;
            esac
            ;;
        produce | p)
            opts="-b --bootstrap --config --format --error-format --timeout -H --key --txn \
                --create --require-existing --heatstrip -q --quiet -v --verbose -h --help"
            ;;
        update)
            opts="-h --help"
            ;;
        group)
            opts="-b --bootstrap --config --format --error-format --timeout -q --quiet -v --verbose -h --help"
            if [ -z "$sub" ]; then
                opts="list describe --all -a $opts"
            elif [ "$sub" = list ]; then
                opts="--all -a $opts"
            fi
            ;;
        topic)
            case "$sub" in
                "") opts="list create delete update -a --all --format" ;;
                list) opts="-a --all --format" ;;
                create) opts="-p --partitions -r --replication-factor -s --set --if-not-exists" ;;
                delete) opts="-y --yes --if-exists" ;;
                update) opts="-p --partitions -s --set --unset" ;;
            esac
            opts="$opts -b --bootstrap --config --error-format --timeout -q --quiet -v --verbose -h --help"
            ;;
        *)
            opts="$commands help -V --version -h --help"
            ;;
    esac
    COMPREPLY=($(compgen -W "$opts" -- "$cur"))
}

complete -F _kite kite
