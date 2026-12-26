# Kafi

## Bugs

* Mac: ._-Dateien ignorieren beim Verzeichnis auflisten (FS)

* consume with offsets=... only works with a new consumer group

## Schema Registry

* support patterns everywhere

* remove custom REST API calls as far as possible and replace by confluent-kafka-python

* support for Schema GUIDs

## Other

* dependencies optional (e.g. Pandas)

* support for new confluent-kafka-python features

* duplicate progress lines

* support for ctrl-c

# Streams

* use pydbsp pluggable state/LMDB for swapping

* bring back multicore support to pydbsp and use it

* test NamedTuple to replace msgpack
