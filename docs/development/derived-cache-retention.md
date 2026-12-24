# Derived cache retention

Schedule keeps one parsed cron expression for all live definitions of a family
that use the same text, and drops it with the last of them. Failed persistence
and rejected batches keep nothing.

The due heap keeps the entries of cancelled and replaced definitions until it
holds more than twice as many entries as there are definitions, plus 32. It is
then rebuilt, so the cost of one change does not grow with the family. A due
scan skips such entries.

The wildcard subscription index numbers the literal segments of its patterns. A
segment is dropped with the last registration that contains it. The index also
keeps up to 4,096 parsed patterns for as long as the broker runs.

Stream retains resource actors only while an append session is active. Resource
READ, LAST and METADATA operations use temporary actors when no live append
session exists; completion or disconnect releases the idle actor. Reconstruction
loads committed offsets and data from StreamStore. Read cleanup checks only the
selected actor, without scanning other resources. The active Stream gauge counts
resident actors and falls when their append sessions finish; committed inventory
is separate and remains storage-backed.
