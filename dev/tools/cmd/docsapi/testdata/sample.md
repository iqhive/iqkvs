# A page with examples

A block that shows its import and uses it correctly:

```go
import (
    "github.com/iqhive/iqkvs/dsn"
    reds "github.com/iqhive/iqkvs/driver/redis"
)

store, err := reds.Open(ctx, reds.Config{Addrs: []string{"redis-0:6379"}})
```

A later block on the same page keeps the alias, and this call is wrong:

```go
other, err := reds.OpenNothing(ctx, reds.Config{})
```

A seeded package nobody imported on this page, named wrongly:

```go
store, err := iqkvs.Open(ctx, "redis://redis-0:6379")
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
store, err := dsn.Open(ctx, "redis://redis-0:6379")
```
