# Rules this repository enforces

These are the rules the checks in `make verify` decide. They are written for a
reader who is about to change something, whether or not that reader is a
person.

- Formatting, vet and lint are the whole of the style rules; the linter is
  configured in `.golangci.yml` and nothing else.
- A generated file is never edited by hand. Change the definition it is
  generated from and regenerate it.
- A comment that states what the code does is a defect. State why.
- A benchmark number in the documentation names the results file it came from.
- A capability is refused when the store is built, not when the call arrives.
- An engine that partitions its data reports `MultiKeyScoped`, not `MultiKey`.
- A new default carries the measurement that justifies it, or it is not a
  default.
- A test that passes without exercising the thing it measures is a failure.
