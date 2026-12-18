#compdef kite

# zsh completion for kite — install as _kite on fpath before compinit runs:
#   mkdir -p ~/.zfunc && cp completions/kite.zsh ~/.zfunc/_kite
#   # in ~/.zshrc: fpath=(~/.zfunc $fpath); autoload -Uz compinit && compinit

# Complete the cluster names under `clusters:` in ./kite.yaml.
_kite_clusters() {
    local -a names
    names=(${(f)"$(awk '/^clusters:/{f=1;next} f&&/^[^ ]/{f=0} f&&/^  [A-Za-z0-9_-]+:/{sub(/^  /,"");sub(/:.*/,"");print}' kite.yaml 2>/dev/null | sort -u)"})
    compadd -a names
}

# Complete @NAME cluster positionals.
_kite_at_targets() {
    local -a names
    names=(${(f)"$(awk '/^clusters:/{f=1;next} f&&/^[^ ]/{f=0} f&&/^  [A-Za-z0-9_-]+:/{sub(/^  /,"@");sub(/:.*/,"");print}' kite.yaml 2>/dev/null | sort -u)"})
    compadd -a names
}

_kite() {
    local -a shared
    shared=(
        '(-b --bootstrap)'{-b,--bootstrap}'[comma-separated host:port brokers]:hosts:'
        '--config[read this properties file]:file:_files'
        '--format[record shape]:format:(value tsv json csv)'
        '--json[one JSON object per record (same as --format json)]'
        '(-q --quiet)'{-q,--quiet}'[suppress summary and progress lines]'
        '(-v --verbose)'{-v,--verbose}'[diagnostics on stderr]'
        '(-h --help)'{-h,--help}'[show help]'
    )

    if (( CURRENT == 2 )); then
        _arguments -s \
            '(-V --version)'{-V,--version}'[print version]' \
            '(-h --help)'{-h,--help}'[show help]' \
            '1:command:(produce p consume c cluster topic group update help)'
        return
    fi

    case "$words[2]" in
        help)
            if (( CURRENT == 3 )); then
                compadd produce p consume c cluster topic group update
            fi
            ;;
        consume | c)
            _arguments -s $shared \
                '(-g --group)'{-g,--group}'[join consumer group]:group:' \
                '(-B --from-beginning)'{-B,--from-beginning}'[start at earliest offset]' \
                '--offset[start at offset N]:offset:' \
                '--partition[read one partition]:partition:' \
                '(-n --max)'{-n,--max}'[stop after MAX records; pair with --idle to bound waits]:max:' \
                '(-t --idle)'{-t,--idle}'[stop after idle duration]:duration:' \
                '(-f --follow)'{-f,--follow}'[never stop on idle]' \
                '--read-uncommitted[include open and aborted transactions]' \
                '*:arg:_kite_at_targets'
            ;;
        cluster)
            if (( CURRENT == 3 )); then
                _arguments -s \
                    '--config[read this config file]:file:_files' \
                    '1:action:(list set init)'
            elif (( CURRENT == 4 )) && [[ "$words[3]" == set ]]; then
                _kite_clusters
            else
                _arguments -s \
                    '--config[read this config file]:file:_files' \
                    '--format[output shape]:format:(json)' \
                    '--json[JSON output]' \
                    '(-q --quiet)'{-q,--quiet}'[suppress the source note]' \
                    '(-v --verbose)'{-v,--verbose}'[diagnostics]' \
                    '(-h --help)'{-h,--help}'[show help]'
            fi
            ;;
        produce | p)
            _arguments -s $shared \
                '-H[add a name: value header]:header:' \
                '--csv[read RFC 4180 CSV (same as --format csv)]' \
                '--key[use CSV column as record key]:column:' \
                '--txn[produce stdin atomically under transactional ID]:id:' \
                '--require-existing[fail if the topic does not exist]' \
                '*:arg:_kite_at_targets'
            ;;
        update)
            _arguments -s '(-h --help)'{-h,--help}'[show help]'
            ;;
        group)
            if (( CURRENT == 3 )); then
                _arguments -s '1:action:(list describe)'
            elif [[ "$words[3]" == list ]]; then
                _arguments -s $shared '(-a --all)'{-a,--all}'[include classic groups]' '*:arg:_kite_at_targets'
            else
                _arguments -s $shared '*:arg:_kite_at_targets'
            fi
            ;;
        topic)
            if (( CURRENT == 3 )); then
                _arguments -s '1:action:(list create delete update)'
            else
                case "$words[3]" in
                    list)
                        _arguments -s $shared \
                            '(-a --all)'{-a,--all}'[include internal topics]'
                        ;;
                    create)
                        _arguments -s $shared \
                            '(-p --partitions)'{-p,--partitions}'[partition count]:partitions:' \
                            '(-r --replication-factor)'{-r,--replication-factor}'[replication factor]:factor:' \
                            '(-s --set)'{-s,--set}'[set a topic config]:KEY=VALUE:' \
                            '--if-not-exists[not an error when the topic exists]'
                        ;;
                    delete)
                        _arguments -s $shared \
                            '(-y --yes)'{-y,--yes}'[delete without confirming]' \
                            '--if-exists[a missing topic is not an error]'
                        ;;
                    update)
                        _arguments -s $shared \
                            '(-p --partitions)'{-p,--partitions}'[grow partition count]:partitions:' \
                            '(-s --set)'{-s,--set}'[set a topic config]:KEY=VALUE:' \
                            '--unset[remove a topic config]:config:'
                        ;;
                esac
            fi
            ;;
    esac
}

_kite "$@"
