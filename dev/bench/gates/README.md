# Regression gates

No machine calibration is retained. Timed comparisons are reports and do not
establish a regression threshold.

The calibration tool can run the sentinel suite against itself in interleaved
pairs and derive a threshold from the resulting spread:

```sh
go run ./dev/tools/cmd/noisecal -machine refbox-amd64 -runs 30
```

A usable calibration needs its source revision, machine configuration and raw
outputs retained alongside the derived thresholds. Recalibrate when the
machine changes and at least every ninety days.

Allocation counts are separate from timing calibration. A new allocation on a
designated zero-allocation path fails its allocation test.
