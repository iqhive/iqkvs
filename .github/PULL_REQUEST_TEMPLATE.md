## What this changes

<!-- One paragraph. Link the design section or criterion it implements. -->

## Checklist

- [ ] `make verify` passes locally
- [ ] Tests added or updated (unit, conformance, model, fuzz seeds as applicable)
- [ ] Fuzz implications considered; new parser or state machine has a fuzz target
- [ ] Hot-path change: allocation, race and benchmark evidence included below
- [ ] Documentation updated (godoc, `docs/`, capability matrix if applicable)
- [ ] CHANGELOG entry added under Unreleased
- [ ] `apidiff` result reviewed; no unintended API break
- [ ] No hand-written performance numbers; every figure is labelled or generated
- [ ] No keys or values are logged, traced, measured or included in error text

## Benchmark evidence

<!--
Required for any change to a hot path. Paste benchstat output from an
interleaved A/B run, and name the machine it ran on.

    make bench-suite SUITE=<name>
    benchstat old.txt new.txt
-->

```
```

## Semantic impact

- [ ] No change to the portable contract
- [ ] Descriptor or capability change (explain, and say which drivers are affected)
- [ ] New `ErrUnsupported` path (explain why emulation is not appropriate)
