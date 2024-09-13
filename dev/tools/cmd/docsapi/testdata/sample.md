# A page with examples

A block that shows its import and uses it correctly:

```go
import (
    "github.com/iqhive/iqkvs/dsn"
    files "github.com/iqhive/iqkvs/driver/file"
)

store, err := files.Open(ctx, files.Config{Dir: "/tmp/iqkvs-doc-example"})
```

A later block on the same page keeps the alias, and this call is wrong:

```go
other, err := files.OpenNothing(ctx, files.Config{})
```

A seeded package nobody imported on this page, named wrongly:

```go
store, err := iqkvs.Open(ctx, "file:///tmp/iqkvs-doc-example")
```

An import path that names no package here:

```go
import _ "github.com/iqhive/iqkvs/driver/nosuch/register"
```

A standard library and a third-party qualifier, neither of which is this
repository's business:

```go
d := time.Second
c := redis.NewClient(&redis.Options{})
os.Getenv("REDIS_PASSWORD")
```

A block that is not Go:

```sh
iqkvs.Nonsense --flag
```

A comment naming something that does not exist is prose, not code:

```go
// dsn.Opeen is spelt that way in nobody's code.
store, err := dsn.Open(ctx, "file:///tmp/iqkvs-doc-example")
```
