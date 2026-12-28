#compdef kite

# zsh completion for kite — install as _kite on fpath before compinit runs:
#   mkdir -p ~/.zfunc && cp completions/kite.zsh ~/.zfunc/_kite
#   # in ~/.zshrc: fpath=(~/.zfunc $fpath); autoload -Uz compinit && compinit

_kite_clusters() {
    local -a names
    case "$config_path" in
        *.[yY][aA][mM][lL] | *.[yY][mM][lL]) [[ -f $config_path ]] || return 1 ;;
        *) return 1 ;;
    esac
    names=(${(f)"$(awk -v prefix="$1" '/^clusters:/{f=1;next} f&&/^[^ ]/{f=0} f&&/^  [A-Za-z0-9_-]+:/{sub(/^  /,prefix);sub(/:.*/,"");print}' <"$config_path" | sort -u)"})
    compadd -a names
}

_kite_action_or_target() {
    if [[ $PREFIX == @* ]]; then
        _kite_clusters @
    else
        compadd -- "$@"
    fi
}

_kite() {
    local -a shared broker list_format
    local cmd action word config_path=kite.yaml
    local -i start i
    if (( CURRENT > 2 )); then
        case "$words[2]" in
            -V | --version) return ;;
            help | -h | --help)
                if (( CURRENT == 3 )); then
                    compadd produce p consume c tail peek replay cluster topic group update
                fi
                return
                ;;
        esac
    fi

    shared=(
        '--config=[read this properties file]:file:_files'
        '--error-format=[stderr error format]:format:(text json)'
        '--timeout=[wall-clock command deadline]:duration:'
        '(-q --quiet)'{-q,--quiet}'[suppress summary and progress lines]'
        '(-v --verbose)'{-v,--verbose}'[diagnostics on stderr]'
        '(-h --help)'{-h,--help}'[show help]'
    )
    broker=('(-b --bootstrap)'{-b,--bootstrap}'[comma-separated host:port brokers]:hosts:')
    list_format=('--format=[output shape]:format:(json)')

    for (( start = 2; start < CURRENT; start++ )); do
        case "$words[start]" in
            -h | --help) continue ;;
            *) break ;;
        esac
    done
    if (( start == CURRENT )); then
        _arguments -s \
            '(-V --version)'{-V,--version}'[print version]' \
            '(-h --help)'{-h,--help}'[show help]' \
            '1:command:(produce p consume c tail peek replay cluster topic group update help)'
        return
    fi

    cmd=$words[start]
    shift $((start - 1)) words
    (( CURRENT -= start - 1 ))
    for (( i = 2; i < CURRENT; i++ )); do
        word=$words[i]
        case "$word" in
            --config) (( i++ )); config_path=${(Q)words[i]} ;;
            --config=*) config_path=${(Q)${word#*=}} ;;
            --format | --error-format | --timeout | -b | --bootstrap | -p | --partitions | -r | --replication-factor | -s | --set | --unset | -g | --group | -H | --key | --txn | -o | --offset | --partition | -n | --max | -t | --idle) (( i++ )) ;;
            -* | @*) ;;
            *) if [[ -z $action ]]; then action=$word; fi ;;
        esac
    done

    case "$cmd" in
        consume | c | tail | peek | replay)
            _arguments -s $shared $broker \
                '--format=[record shape]:format:(value tsv json)' \
                '(-g --group)'{-g,--group}'[join consumer group]:group:' \
                '--group-protocol=[consumer group protocol]:mode:(consumer classic)' \
                '--group-instance-id=[static group member ID]:id:' \
                '--regex=[subscribe to matching topic names]:pattern:' \
                '(-o --offset)-o+[start, end, N, -N, or a lookback like 5m]:offset:(start end)' \
                '(-o --offset)--offset=[start, end, N, -N, or a lookback like 5m]:offset:(start end)' \
                '--partition[read one partition]:partition:' \
                '(-n --max)'{-n,--max}'[stop after MAX records; pair with --idle to bound waits]:max:' \
                '--idle[stop after idle duration]:duration:' \
                '(-f --follow)'{-f,--follow}'[never stop on idle]' \
                '--read-uncommitted[include open and aborted transactions]' \
                '--heatstrip[show live per-partition activity and lag]' \
                '*:arg: _kite_clusters @'
            ;;
        cluster)
            case "$action" in
                "") _arguments -s $shared '1:action:(list set init)' ;;
                list) _arguments -s $shared $list_format '1:action:' ;;
                set) _arguments -s $shared '1:action:' '2:cluster: _kite_clusters ""' ;;
                init) _arguments -s $shared '--confluent[set up a Confluent Cloud cluster]' '1:action:' ;;
                *) _arguments -s $shared '1:action:' ;;
            esac
            ;;
        produce | p)
            _arguments -s $shared $broker \
                '--format=[record shape]:format:(value tsv json csv)' \
                '-H[add a name: value header]:header:' \
                '--key[use CSV column as record key]:column:' \
                '--txn[produce stdin atomically under transactional ID]:id:' \
                '--create[explicitly create a missing topic]' \
                '--require-existing[fail if the topic does not exist]' \
                '--heatstrip[show live per-partition activity]' \
                '*:arg: _kite_clusters @'
            ;;
        update)
            _arguments -s '(-h --help)'{-h,--help}'[show help]'
            ;;
        group)
            local -a group_args
            group_args=($shared $broker '--format=[output shape]:format:(tsv json)')
            case "$action" in
                "" | list) group_args+=('(-a --all)'{-a,--all}'[include classic groups]') ;;
            esac
            case "$action" in
                "") _arguments -s $group_args '*:arg: _kite_action_or_target list describe' ;;
                *) _arguments -s $group_args '*:arg: _kite_clusters @' ;;
            esac
            ;;
        topic)
            shared+=($broker)
            case "$action" in
                "" | list)
                    local topic_positionals='*:arg: _kite_clusters @'
                    if [[ -z $action ]]; then
                        topic_positionals='*:arg: _kite_action_or_target list create delete update'
                    fi
                    _arguments -s $shared $list_format \
                        '(-a --all)'{-a,--all}'[include internal topics]' \
                        "$topic_positionals"
                    ;;
                create)
                    _arguments -s $shared \
                        '(-p --partitions)'{-p,--partitions}'[partition count]:partitions:' \
                        '(-r --replication-factor)'{-r,--replication-factor}'[replication factor]:factor:' \
                        '*'{-s,--set}'[set a topic config]:KEY=VALUE:' \
                        '--if-not-exists[not an error when the topic exists]' \
                        '*:arg: _kite_clusters @'
                    ;;
                delete)
                    _arguments -s $shared \
                        '(-y --yes)'{-y,--yes}'[delete without confirming]' \
                        '--if-exists[a missing topic is not an error]' \
                        '*:arg: _kite_clusters @'
                    ;;
                update)
                    _arguments -s $shared \
                        '(-p --partitions)'{-p,--partitions}'[grow partition count]:partitions:' \
                        '*'{-s,--set}'[set a topic config]:KEY=VALUE:' \
                        '*--unset[remove a topic config]:config:' \
                        '*:arg: _kite_clusters @'
                    ;;
            esac
            ;;
    esac
}

_kite "$@"
