# Store design sketch

The initial question is whether a small storage interface can support both
in-process maps and remote services without hiding important differences.
The root package currently reserves the module name; the contracts still need
implementation and tests.

## Questions for the first implementation

- How should callers distinguish missing keys, cancellation and bad input?
- Which operations belong in the minimum interface?
- How can a constructor explain that a requested guarantee is unavailable?
- Who owns returned buffers and the resources used by an open store?

Start with explicit configuration and a small dependency surface. Add optional
operations only when an implementation can demonstrate their semantics.
A benchmark target describes a question to measure, not a result.
