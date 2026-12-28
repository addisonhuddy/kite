# fish completion for kite — install with
#   mkdir -p ~/.config/fish/completions && cp completions/kite.fish ~/.config/fish/completions/

function __kite_is_help
    contains -- (commandline -opc)[2] help -h --help
end

function __kite_is_version
    contains -- (commandline -opc)[2] -V --version
end

function __kite_context
    not __kite_is_help; or return 1
    not __kite_is_version; or return 1
    set -l cmd ''
    set -l action ''
    set -l skip 0
    for word in (commandline -opc)[2..-1]
        if test -z "$cmd"
            switch "$word"
                case -h --help
                    continue
            end
            set cmd "$word"
            continue
        end
        if test $skip -eq 1
            set skip 0
            continue
        end
        switch "$word"
            case --config --format --error-format --timeout -b --bootstrap -p --partitions -r --replication-factor -s --set --unset
                set skip 1
            case '-*' '@*'
            case '*'
                set action "$word"
                break
        end
    end
    contains -- "$cmd" (string split ' ' -- "$argv[1]"); or return 1
    if set -q argv[2]
        contains -- "$action" $argv[2..-1]; or return 1
    end
    return 0
end

function __kite_cluster_names
    set -l file kite.yaml
    set -l next
    for word in (commandline -opc)[2..-1]
        switch "$next"
            case config
                set file "$word"
                set next
                continue
            case other
                set next
                continue
        end
        switch "$word"
            case --config
                set next config
            case '--config=*'
                set file (string replace -- '--config=' '' "$word")
            case --format --error-format --timeout -b --bootstrap -p --partitions -r --replication-factor -s --set --unset -g --group -H --key --txn -o --offset --partition -n --max -t --idle
                set next other
        end
    end
    test -f "$file"; or return
    switch (string lower -- "$file")
        case '*.yaml' '*.yml'
            awk -v prefix="$argv[1]" '/^clusters:/{f=1;next} f&&/^[^ ]/{f=0} f&&/^  [A-Za-z0-9_-]+:/{sub(/^  /,prefix);sub(/:.*/,"");print}' <"$file" | sort -u
    end
end

# First word: the commands (plus the p/c aliases).
complete -c kite -n "__kite_context ''" -f -a 'produce p consume c tail peek replay cluster topic group update help'
complete -c kite -n '__kite_is_version' -f
complete -c kite -n '__kite_is_help' -f
complete -c kite -n '__kite_is_help; and test (count (commandline -opc)[2..-1]) -eq 1' -f -a 'produce p consume c tail peek replay cluster topic group update'

complete -c kite -n "__kite_context group ''" -f -a 'list describe'
complete -c kite -n "__kite_context group '' list" -s a -l all -d 'Include classic groups'
complete -c kite -n '__kite_context group' -l format -d 'Output shape' -xa 'tsv json'

# Cluster names from the selected config for @NAME positionals.
complete -c kite -n '__kite_context "produce p consume c tail peek replay topic group"' -f -a '(__kite_cluster_names @)'

complete -c kite -n '__kite_context "produce p consume c tail peek replay cluster topic group"' -s q -l quiet -d 'Suppress summary and progress lines'
complete -c kite -n '__kite_context "produce p consume c tail peek replay cluster topic group"' -s v -l verbose -d 'Diagnostics on stderr'
complete -c kite -n '__kite_context "produce p consume c tail peek replay cluster topic group update"' -s h -l help -d 'Show help'
complete -c kite -n '__kite_context "produce p consume c tail peek replay topic group"' -s b -l bootstrap -d 'Comma-separated host:port brokers' -x
complete -c kite -n '__kite_context "produce p consume c tail peek replay cluster topic group"' -l config -d 'Read this properties file' -rF
complete -c kite -n '__kite_context "produce p consume c tail peek replay cluster topic group"' -l error-format -d 'Stderr error format' -xa 'text json'
complete -c kite -n '__kite_context "produce p consume c tail peek replay cluster topic group"' -l timeout -d 'Wall-clock command deadline' -x

# produce and consume.
complete -c kite -n '__kite_context "produce p"' -l format -d 'Record shape' -xa 'value tsv json csv'
complete -c kite -n '__kite_context "consume c tail peek replay"' -l format -d 'Record shape' -xa 'value tsv json'

# produce only.
complete -c kite -n '__kite_context "produce p"' -s H -d 'Add a name: value header' -x
complete -c kite -n '__kite_context "produce p"' -l key -d 'Use CSV column as record key' -x
complete -c kite -n '__kite_context "produce p"' -l txn -d 'Produce stdin atomically under transactional ID' -x
complete -c kite -n '__kite_context "produce p"' -l create -d 'Explicitly create a missing topic'
complete -c kite -n '__kite_context "produce p"' -l require-existing -d 'Fail if the topic does not exist'
complete -c kite -n '__kite_context "produce p"' -l heatstrip -d 'Show live per-partition activity'

# consume only.
complete -c kite -n '__kite_context "consume c tail peek replay"' -s g -l group -d 'Join consumer group' -x
complete -c kite -n '__kite_context "consume c tail peek replay"' -l group-protocol -d 'Consumer group protocol' -xa 'consumer classic'
complete -c kite -n '__kite_context "consume c tail peek replay"' -l group-instance-id -d 'Static group member ID' -x
complete -c kite -n '__kite_context "consume c tail peek replay"' -l regex -d 'Subscribe to matching topic names' -x
complete -c kite -n '__kite_context "consume c tail peek replay"' -s o -l offset -d 'Start, end, N, -N, or a lookback like 5m' -xa 'start end'
complete -c kite -n '__kite_context "consume c tail peek replay"' -l partition -d 'Read one partition' -x
complete -c kite -n '__kite_context "consume c tail peek replay"' -s n -l max -d 'Stop after MAX records' -x
complete -c kite -n '__kite_context "consume c tail peek replay"' -l idle -d 'Stop after idle duration' -x
complete -c kite -n '__kite_context "consume c tail peek replay"' -s f -l follow -d 'Never stop on idle'
complete -c kite -n '__kite_context "consume c tail peek replay"' -l heatstrip -d 'Show live per-partition activity and lag'
complete -c kite -n '__kite_context "consume c tail peek replay"' -l read-uncommitted -d 'Include open and aborted transactions'

# cluster.
complete -c kite -n "__kite_context cluster ''" -f -a 'list set init'
complete -c kite -n '__kite_context cluster list' -l format -d 'Output shape' -xa 'json'
complete -c kite -n '__kite_context cluster set' -f -a '(__kite_cluster_names)'
complete -c kite -n '__kite_context cluster init' -l confluent -d 'Set up a Confluent Cloud cluster'

# topic.
complete -c kite -n "__kite_context topic ''" -f -a 'list create delete update'
complete -c kite -n "__kite_context topic '' list" -s a -l all -d 'Include internal topics'
complete -c kite -n "__kite_context topic '' list" -l format -d 'Output shape' -xa 'json'
complete -c kite -n '__kite_context topic create update' -s p -l partitions -d 'Partition count' -x
complete -c kite -n '__kite_context topic create' -s r -l replication-factor -d 'Replication factor' -x
complete -c kite -n '__kite_context topic create update' -s s -l set -d 'Set a topic config KEY=VALUE' -x
complete -c kite -n '__kite_context topic update' -l unset -d 'Remove a topic config' -x
complete -c kite -n '__kite_context topic delete' -s y -l yes -d 'Delete without confirming'
complete -c kite -n '__kite_context topic delete' -l if-exists -d 'A missing topic is not an error'
complete -c kite -n '__kite_context topic create' -l if-not-exists -d 'An existing topic is not an error'
