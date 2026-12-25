# Preview and replay events, then follow a live stream with kite v0.6.0.
#
#   vhs examples/demo.tape        -> examples/demo.gif
#
# Needs: VHS, kite on PATH, and a disposable Kafka 4.0+ broker on localhost:9092.
# This tape deletes and recreates the `events` topic.

Require kite

Output examples/demo.gif

Set Shell bash
Set FontSize 22
Set Width 1260
Set Height 640
Set Padding 24
Set Theme "Catppuccin Mocha"
Set TypingSpeed 25ms
Set Framerate 30

Env BOOTSTRAP_SERVERS "localhost:9092"

Hide
Type@1ms `unset HISTFILE; set +m; kite topic delete -y -q --if-exists events && kite topic create -q -p 3 events`
Enter
Wait
# These keys route to three different partitions; emit compact JSON values.
Type@1ms `event() { printf '%s\t{"order":%d,"event":"%s","total":%d}\n' "$1" "$2" "$3" "$4"; }; batch() { event retail "$1" placed 24; event web "$(( $1 + 1 ))" paid 38; event mobile "$(( $1 + 2 ))" shipped 52; }`
Enter
Type@1ms `for ((i=1001; i<1019; i+=3)); do batch "$i"; done | kite produce -q --require-existing events && clear`
Enter
Wait
Show

# Preview the last ten records without spelling out offsets or a limit.
Type "kite peek events"
Enter
Sleep 2.8s

# Replay one partition from the beginning, as tab-separated records.
Type "kite replay events --partition 0 -n 6 --format tsv"
Enter
Sleep 3s

Hide
Type@1ms `({ sleep 1.5; for ((i=2001; i<2061; i+=4)); do batch "$i"; event web "$(( i + 3 ))" refunded 12; sleep 0.8; done; } | kite produce -q --require-existing events) >/dev/null 2>&1 & producer=$!; clear`
Enter
Wait
Show

# Follow the live stream; give the sticky bar time to collect rate samples.
Type "kite tail events"
Enter
Sleep 3.2s

Type "h"
Sleep 2.6s

Type "f"
Sleep 1.5s
Type "f"
Sleep 1.5s

Type "p"
Sleep 1.5s
Type "p"
Sleep 1.2s
Ctrl+C
Sleep 1.7s

Hide
Type@1ms `wait "$producer"; kite topic delete -y -q --if-exists events`
Enter
Wait
