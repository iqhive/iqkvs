# Live Firestore checks

The optional live suite exercises the configured Native-mode database:

```sh
IQKVS_FIRESTORE_LIVE=1 \
IQKVS_FIRESTORE_LIVE_PROJECT=your-project \
IQKVS_FIRESTORE_LIVE_DATABASE=your-database \
go test ./driver/firestore -run '^TestLiveConformance$' -count=1 -timeout 30m
```

The suite allocates a collection for the run and cleans it up afterwards.
Retain the source revision, client and database configuration, commands and
complete output when recording a result. This directory contains instructions,
not retained production probe outputs or measured timing bounds.
