# jdbc.core for jolt

A SQLite and PostgreSQL database library for [jolt](https://github.com/jolt-lang/jolt)
(Clojure on Chez Scheme). It binds the system **libsqlite3** and **libpq**
directly through `jolt.ffi` — jolt's foreign-function interface — and runs the
real [clojure.jdbc](https://github.com/yogthos/clojure.jdbc) on top of them, plus
a small [next.jdbc](https://github.com/seancorfield/next-jdbc) surface. No jolt
built-in, no JVM: the native binding lives here, and the API is the published
library rather than a copy of it.

`jdbc.core` is clojure.jdbc itself. This library supplies the `java.sql` surface
it drives (`db.jdbc-shim`) over the native drivers, so its own documentation and
semantics apply as written.

```clojure
(require '[db.jdbc])                                       ; registers the shim, once
(require '[jdbc.core :as jdbc])
(with-open [conn (jdbc/connection "sqlite::memory:")]      ; or "postgres://user:pw@host/db"
  (jdbc/execute! conn "create table p (id integer primary key, name text)")
  (jdbc/insert! conn :p {:name "ada"})                     ; -> (1), one result per row
  (jdbc/fetch conn ["select * from p where name = ?" "ada"]))
```

Require `db.jdbc` once before `jdbc.core`, and before anything else that pulls it
in. It has to be loaded first because clojure.jdbc's namespaces resolve the
`java.sql` constants as they compile, and it is what points connection
construction at the native drivers instead of `DriverManager`.

`fetch`/`fetch-one`, `execute!`, `insert!`/`insert-multi!`/`update!`/`delete!`,
`prepared-statement`, and `atomic` (transactions with nested savepoints) are
supported on both backends. Queries are strings or sqlvecs (`[sql & params]`,
JDBC `?` placeholders — rewritten to `$N` for postgres).

Generated keys depend on the driver. SQLite and PostgreSQL come back through
`RETURNING`, since neither has a JDBC generated-keys channel. `{:returning true}`
(or `:all`) asks for the whole row, which is what postgres' own driver gives; a
sequence of column names asks for those. Without it there are no generated keys
to report, so `insert!` falls back to the update count, exactly as clojure.jdbc
does on a driver that has none. A driver registered with `:returning? false`
(MySQL, say) can report an `:insert-id` instead, and its generated keys answer
`{:GENERATED_KEY n}`, Connector/J's name, holding the first id of a multi-row
INSERT.

`insert!` with `{:returning [:id]}` answers `({:id 1})`. `next.jdbc`'s
`execute!` and `execute-one!` honour `:return-keys`: a RETURNING driver answers
the row (`RETURNING *`, or the names when it is a vector), and any other driver
answers `{:GENERATED_KEY n}` when the statement made an id. `next.jdbc.sql/insert!`
asks for keys unless told otherwise, so it answers the generated keys map, the
whole inserted row on SQLite and PostgreSQL, as next.jdbc does;
`{:return-keys false}` gives `{:next.jdbc/update-count 1}` instead.

`next.jdbc.sql` has upstream's full surface: `query`, `insert!`,
`insert-multi!`, `update!`, `delete!`, `find-by-keys`, `aggregate-by-keys` and
`get-by-id`, with the builders in `next.jdbc.sql.builder`. Each takes a
connection, a datasource or a db-spec, and the upstream options: `:columns`
(including `[col alias]` and `["expr" alias]`), `:order-by`, `:suffix`,
`:table-fn` / `:column-fn`, `:batch`, and the pagination options `:top`,
`:limit`, `:offset` and `:fetch`. Upstream writes those in SQL Server, MySQL or
ANSI syntax; here they all become `LIMIT`/`OFFSET`, which both SQLite and
PostgreSQL accept, so any of them works on either backend. Only one of `:top`,
`:limit` and `:fetch` can be given at a time.

Batches compile their statement once. `next.jdbc/execute-batch!` and JDBC
`PreparedStatement.executeBatch` bind each parameter group to one prepared
statement; on PostgreSQL with libpq 14 or newer the executions are pipelined, so
a batch costs one round trip per 500 groups instead of one per row (older libpq
still prepares once, but waits on each row). Outside a transaction a batch runs
in one of its own, so it lands whole or not at all; inside one it joins it.
`insert-multi!` with `:batch` writes multi-row `INSERT`s sized to the
parameter limit and runs them as one such batch.

## Migratus

[migratus](https://github.com/yogthos/migratus) runs on the `next.jdbc` surface
here, but two of its dependencies have to be replaced. Its `next.jdbc` would
shadow this library's, so exclude it, and `clojure.tools.logging` from Maven
fails at load with "Valid logging implementation could not be found", so
override it with [jolt-lang/logging](https://github.com/jolt-lang/logging),
which provides the same namespace:

```clojure
{:deps {io.github.jolt-lang/db {:git/url "https://github.com/jolt-lang/db" :git/sha "..."}
        migratus/migratus {:git/url "https://github.com/yogthos/migratus"
                           :git/sha "fbc7e90d48b7b11bf83c498883fa5e7fcde3720d" ; 1.6.9
                           :exclusions [com.github.seancorfield/next.jdbc]}
        org.clojure/tools.logging {:git/url "https://github.com/jolt-lang/logging"
                                   :git/tag "v0.0.2" :git/sha "ec6747e55583118d881faf4ab41e68d7e587ce4c"}}}
```

Pass migratus a `:connection-uri` such as `"jdbc:sqlite:app.db"` or a
`postgres://` uri.

## Binary values

A byte array parameter binds as a SQLite `blob` / postgres `bytea`, and those
columns read back as byte arrays. The bytes round-trip exactly, so embedded NULs,
non-UTF-8 bytes, and empty payloads all survive.

```clojure
(jdbc/execute! conn "create table doc (id integer primary key, body blob)")
(jdbc/insert! conn :doc {:body (byte-array [0 255 65])})
(:body (jdbc/fetch-one conn "select body from doc"))   ; -> byte array
```

On postgres a byte array is sent in binary with its type given as `bytea`, so it
does not depend on the statement offering a `bytea` column for the server to infer
one from. `["select ? as c" (byte-array [1 2])]` binds a `bytea` and reads back as
bytes rather than inferring text.

## next.jdbc surface

The `next.jdbc` namespace carries the upstream calling conventions over the
same drivers: `get-datasource` / `get-connection`, `execute!` / `execute-one!`
(rows for a result set, `{:next.jdbc/update-count n}` otherwise), `plan` (a
reducible over the rows), `execute-batch!` (one SQL across a seq of parameter
groups, answering per-group update counts), and `with-transaction` with its
options map (`:isolation`, `:read-only`, `:rollback-only`). On postgres
`:isolation` runs the transaction at that level. sqlite has only SERIALIZABLE
and READ UNCOMMITTED, so like its JDBC driver it runs READ COMMITTED and
REPEATABLE READ as SERIALIZABLE. Every operation
takes a connection, a datasource, or a db-spec; a datasource or spec opens a
connection owned by that call. Rows are unqualified lower-cased keyword maps —
the drivers cannot see table names, so upstream's qualified default is not
reproducible, and `next.jdbc.result-set` builder markers are accepted and
ignored.

`plan` streams. Rows are produced as the reduce asks for them, a `reduced`
value stops the query, and the statement (and a connection plan opened from a
datasource or spec) is released however the reduce ends. SQLite steps the
statement one row at a time. PostgreSQL inside a transaction reads through a
cursor, `:fetch-size` rows per `FETCH` (default 1000), so the reducing function
can keep using the same connection. Outside a transaction, or for a statement a
cursor cannot hold such as `INSERT ... RETURNING`, the rows arrive in single-row
mode (chunks of `:fetch-size` on libpq 17+) and the connection is busy until
the reduce ends; stopping a plain query early there cancels it.

A datasource is `db.datasource`: an explicit `open-datasource` / `acquire` /
`release` / `close-datasource` lifecycle over the drivers. `open-datasource`
is a connection factory: each acquire opens a connection and closing it closes
it. For a pool, use `pooled-datasource` (below).

## Connection pooling

`db.datasource/pooled-datasource` keeps connections open and lends them out.
Closing a borrowed connection gives it back. Everything that takes a datasource
takes a pooled one: next.jdbc operations, `with-transaction`, and
`(jdbc/connection ds)`.

The pool is modelled on [HikariCP](https://github.com/brettwooldridge/HikariCP)
and takes the options [hikari-cp](https://github.com/tomekw/hikari-cp)
documents, under the same names.

```clojure
(require '[db.datasource :as ds] '[next.jdbc :as jdbc])
(def db (ds/pooled-datasource "sqlite:app.db"
          {:maximum-pool-size 4
           :connection-init-sql ["PRAGMA journal_mode = WAL" "PRAGMA busy_timeout = 5000"]}))
(jdbc/execute! db ["select * from users where id = ?" 1])   ; borrows and returns
(ds/stats db)   ; {:pool-name "db-pool-1" :maximum-pool-size 4 :minimum-idle 0
                ;  :open 1 :idle 1 :in-use 0 :validating 0 :waiting 0
                ;  :suspended false :closed false}
(ds/close-datasource db)
```

The pool's options:

| option | default | |
|---|---|---|
| `:maximum-pool-size` | 10 | most connections open at once, borrowed or idle |
| `:minimum-idle` | 0 | idle connections the housekeeper keeps ready; 0 opens nothing until one is asked for |
| `:connection-timeout` | 30000 | how long a borrower waits for a connection before an `SQLException` |
| `:validation-timeout` | 5000 | the most a borrower waits for a liveness check to answer; 0 waits for as long as it takes. Left out, it stays below a shorter `:connection-timeout` |
| `:idle-timeout` | 600000 | retire a connection idle this long, never below `:minimum-idle` (0: never) |
| `:max-lifetime` | 1800000 | retire a connection this old, spread by up to 2.5% (0: never) |
| `:keepalive-time` | 0 | check a connection idle this long, so one the network dropped is replaced before it is needed (0: never) |
| `:leak-detection-threshold` | 0 | report a connection still borrowed this long, and every this long again until it comes back (0: never; otherwise at least 2000) |
| `:validate-after-ms` | 1000 | an idle connection older than this is checked before reuse (0: every time) |
| `:housekeeping-period-ms` | 30000 | how often the housekeeper looks at the pool |
| `:pool-name` | generated | its name in stats and leak reports |
| `:allow-pool-suspension` | false | whether `suspend!` is allowed |
| `:on-leak` | prints to `*err*` | `(fn [report])`, called for each leak report |
| `:metrics-tracker` | | `(fn [event info])`, called as connections are created, lent, retired and lost |

The options about the connections the pool hands out:

| option | default | |
|---|---|---|
| `:connection-init-sql` | | SQL string, or vector of them, run once on each new connection, before `:init` |
| `:init` | | `(fn [conn])`, run once on each new connection with a connection jdbc.core and next.jdbc both accept |
| `:connection-test-query` | | SQL that proves a connection is alive, asked instead of the driver's own check |
| `:auto-commit` | true | false hands out connections already in a transaction |
| `:read-only` | | whether connections start read-only (wins over the spec's) |
| `:transaction-isolation` | | the level connections start at: `:serializable`, `8`, `"TRANSACTION_SERIALIZABLE"` |
| `:pool-fn` | `db.pool/fixed-pool` | `(fn [connector opts] pool)` for another pool implementation |

`:connection-init-sql` and `:init` are where PRAGMAs and postgres `SET`s go;
the spec's `:read-only`, `:isolation-level` and `:schema` are applied there too.
Options are checked: a value of the wrong shape throws `IllegalArgumentException`,
and so does a name from before 0.7.0, with what it is called now (`:max-size` is
`:maximum-pool-size`, `:acquire-timeout-ms` is `:connection-timeout`, and so on)
or a name nobody knows. With a `:pool-fn`, unknown names are passed on to it.

### What the pool does

With `:minimum-idle` above 0 the pool opens that many connections at once and
keeps that many idle beside the borrowed ones, up to `:maximum-pool-size`; with the default 0 nothing is opened until the first borrow,
and the pool shrinks back to nothing when it sits idle. A housekeeper thread
watches the pool every `:housekeeping-period-ms`, and sooner when a leak report
falls due. On each pass it retires connections past `:max-lifetime`, retires
idle connections down to `:minimum-idle` after `:idle-timeout`, checks for
`:keepalive-time` the idle connections that have sat at least that long, tops
the pool back up to `:minimum-idle` after connections are lost, and reports
leaks. The thread is a daemon: a pool nobody closed does not hold the process
open, and it lets go of the pool once the pool is empty.

`(ds/metrics db)` is `stats` plus `:housekeeping` and the counters:

```clojure
(ds/metrics db) ; stats, plus
                ; :housekeeping true, :created 1 :retired 0 :acquired 1 :released 1
                ; :timeouts 0 :validation-failures 0 :validation-timeouts 0 :leaks 0
                ; :housekeeper-errors 0 :connect-failed 0
```

The connection returned most recently is the one lent again, so under light
traffic the same connection stays in use and the others stand idle long enough
to be retired.

A connection is checked before it is handed out only when it has sat idle for
`:validate-after-ms`; the check is the driver's (postgres asks the server
`SELECT 1`) or `:connection-test-query`. `:validation-timeout` bounds how long a
borrower waits for the check: one that outlives it is given up on and the
borrower gets another connection. The connection being checked is not closed
under the check — a native handle may still be inside the driver — it keeps its
place until the check returns and is destroyed then. `:validation-timeout 0`
waits for the check however long it takes.

When a connection comes back in a transaction (autocommit off, or a raw
`BEGIN`), it is rolled back. When its read-only, isolation or schema setting was
changed and not restored, it is closed instead of reused, so the next borrower
gets the session the setup made. `:auto-commit false` hands out a connection
already in a transaction, so a borrower that closes without committing is rolled
back; `jdbc/atomic` and `next.jdbc/with-transaction` commit as usual. A SQLite
`:memory:` database is capped at one connection, since each connection to it is
a separate database; a nested borrow from it waits for the outer one. A driver's
cap bounds `:minimum-idle` too. A borrower that times out gets an `SQLException`
with SQLState `08001`, and one borrowing from a closed datasource gets `08003`.

### Leaks, suspension, lifecycle

A connection still borrowed `:leak-detection-threshold` after it was lent is
reported to `:on-leak` — by default a line on `*err*` — with the pool's name,
the thread that borrowed it, how long it has been out, and the call chain that
reached `acquire`. It is reported again every threshold until it comes back,
and once more when it does:

```clojure
{:event :leak :pool-name "db-pool-1" :held-ms 2003
 :thread {:name "worker-1" :id 12}
 :frames [{:fn my.app/handle :file "my/app.clj" :line 42} ...]
 :report 1}
```

`(ds/suspend! db)` stops the pool lending until `(ds/resume! db)`, which wakes
the borrowers that waited; `close-datasource` wakes them with `08003` instead.
A pool only suspends with `:allow-pool-suspension true`; the housekeeper rests
while it is suspended. Borrowers already waiting for a connection when the pool
is suspended still take what comes back.

`ds/closed?`, `ds/running?`, `ds/suspended?`, `ds/pool-name` and `ds/metrics`
answer the rest.

`jdbc.core/fetch`, `execute!`, `insert!` and the other one-shot operations,
given a datasource, borrow a connection for the call and give it back.
`prepared-statement` and `fetch-lazy` return objects tied to their connection,
so borrow one with `with-open` for those:

```clojure
(with-open [conn (jdbc.core/connection db)]
  (with-open [cursor (jdbc.core/fetch-lazy conn "select * from big")] ...))
```

### Extending the pool

`db.pool` defines two protocols. `Connector` makes and recycles one kind of
resource (`connect`, `valid?`, `reset`, `destroy`); `Pool` lends them
(`acquire`, `release`, `close!`, `stats`, `metrics`, `pool-name`, `closed?`,
`suspended?`, `suspend!`, `resume!`). `db.pool/fixed-pool` is a `Pool` over any
`Connector`, with the options above, so a library with its own database or
resource can pool it without the JDBC layer, and one with its own pooling
strategy implements `Pool` and passes it as `:pool-fn`. A `Pool` that leaves out
the methods added in 0.7.0 still works: they answer defaults, or refuse
(`suspend!`).

A driver registered with `register-driver!` is pooled through three optional
keys (see the table below): `:valid?` to detect a dead handle, `:in-transaction?`
to catch a transaction opened with raw SQL, and `:max-pool-size` to cap a pool
for specs that cannot share (as SQLite does for `:memory:`). Without them a
connection is trusted to be alive and only shim-level transactions are rolled
back.

## PostgreSQL value model

Typed columns normalize to conventional values on the way out: `uuid` columns
read as uuids, `numeric` as `bigdec` (it used to go through `parse-double`,
losing precision), `date`/`time`/`timestamp`/`timestamptz` as `java.time`
values (`LocalDate`/`LocalTime`/`LocalDateTime`/`OffsetDateTime` — a
deliberate divergence from JDBC's `java.sql.Timestamp`, which jolt does not
model), and arrays of the common element types as vectors (quoting, `NULL`
elements and nesting honoured). A value the parser cannot read — postgres
`infinity`, say — keeps its text form rather than throwing on a read path.

Parameters: uuids and temporal values bind as their text form and postgres
infers the type; a vector binds as an array literal, which pairs with a cast
at the use site (`?::text[]`). SQLite stores anything it does not know as text.

## Errors

Database errors satisfy `(catch java.sql.SQLException ...)`, so code written
against the JDBC contract works unchanged. Migratus depends on this: its
`table-exists?` probe catches `SQLException` to decide whether it still needs to
create `schema_migrations`. Errors raised by the drivers themselves also carry
`:jdbc/sql-error true` in their `ex-data`.

A driver that knows the failure's SQLState and vendor error code puts them in
that same `ex-data` as `:jdbc/sql-state` (a string) and `:jdbc/error-code` (an
int), and `getSQLState` and `getErrorCode` answer them, on `SQLException` and on
the `BatchUpdateException` a batch raises. Without them those answer nil and 0.
SQLite and PostgreSQL don't send them yet.

## Registering a driver

Vendor dispatch goes through a registry in `db.jdbc-shim`. SQLite and PostgreSQL
are registered through it, and a driver in another library can register the same
way. `(register-driver! vendor-kw driver-map)` adds the driver, and registering
the same vendor again replaces it. A uri string is matched against each driver's
`:uri-prefixes` in registration order, after one leading `jdbc:` comes off. A
dbspec map is matched on `:subprotocol`, `:vendor` or `:dbtype` against
`:vendor-names`, lower-cased.

| key | shape |
|---|---|
| `:uri-prefixes` | vector of strings, matched against the uri |
| `:vendor-names` | set of lower-case strings |
| `:connect` | `(fn [uri-or-spec-map] handle)`; a failure throws ex-info with `{:jdbc/sql-error true}` |
| `:close` | `(fn [handle] nil)` |
| `:query-raw` | `(fn [handle sql params] {:labels [..] :rows [[..]]})` |
| `:update` | `(fn [handle sql params] count)` |
| `:execute-any` | `(fn [handle sql params] {:labels :rows :count})` |
| `:execute-batch` | `(fn [handle sql groups] [{:labels :rows :count} ...])` |
| `:max-params` | `(fn [handle] n)` |
| `:product-name` | string, what `getDatabaseProductName` answers |
| `:isolation` | int, the `java.sql.Connection` isolation constant reported before anyone sets one |
| `:returning?` | boolean, whether generated keys come back through `RETURNING` |
| `:class-names` | optional, driver class names that `Class/forName` should find |
| `:read-only?` | optional, `(fn [handle] bool)`, the initial `isReadOnly` (default false) |
| `:set-read-only!` | optional, `(fn [handle bool] nil)`; it may throw to refuse |
| `:set-schema!` | optional, `(fn [handle schema] nil)`; without it `setSchema` does nothing |
| `:set-isolation!` | optional, `(fn [handle level in-transaction?] nil)`, called with one of 1, 2, 4, 8; without it the level is only recorded |
| `:get-isolation` | optional, `(fn [handle] level)`; without it `getTransactionIsolation` answers the last level set, or `:isolation` |
| `:valid?` | optional, `(fn [handle] bool)`, whether a pooled idle handle can be reused; without it it is trusted |
| `:in-transaction?` | optional, `(fn [handle] bool)`, whether a transaction is open however it began; a pool rolls it back on return |
| `:max-pool-size` | optional, `(fn [uri-or-spec-map] n-or-nil)`, the most connections a pool for this spec may hold |

```clojure
(db.jdbc-shim/register-driver! :mydb
  {:uri-prefixes ["mydb:"] :vendor-names #{"mydb"} :product-name "MyDB"
   :isolation 4 :returning? false :max-params (fn [h] 65535)
   :connect my/connect :close my/close :query-raw my/query-raw
   :update my/update :execute-any my/execute-any :execute-batch my/execute-batch})
```

## Layout

- `db.sqlite` / `db.pg` — the native drivers (jolt.ffi bindings).
- `db.jdbc-shim` — the `java.sql` surface clojure.jdbc drives, over those drivers.
- `db.pool` — the `Connector` and `Pool` protocols and `fixed-pool`.
- `db.datasource` — plain and pooled datasources.
- `db.jdbc` — the entry point: loads the shim, then clojure.jdbc on top of it.
- `jdbc.core` — clojure.jdbc itself, pulled in as a dependency.
- `next.jdbc` (+ `.sql`/`.prepare`/`.result-set`/`.transaction`) — the next.jdbc
  surface migratus and similar tools use.

## Requirements

`jolt` **v0.8.0 or newer** on PATH; the system `libsqlite3` (preinstalled on macOS
and most Linux distros). PostgreSQL support additionally needs `libpq` at runtime.

The version floor is not cosmetic, and `deps.edn` declares it as
`:jolt/min-version "0.8.0"`. In jolt 0.8.0 `jolt.ffi/write` takes the value
before the offset, and the native bindings here are written that way. An older
runtime reads the same call with the two integers swapped, so it writes to the
wrong place instead of failing.

The shim also needs three host fixes that landed in v0.7.3: `with-open` on a
`reify`, a parenthesised `(Class/FIELD)` reading the field, and a protocol
extended to a library-declared class actually dispatching. On a jolt older than
that, this library fails at load or at the first connection.

## Test

```bash
jolt -M:test                                   # sqlite
JOLT_TEST_PG_URI=postgres://... jolt -M:test   # also runs the postgres suite
```

## Releasing

`CHANGELOG.md` lists changes under `## [Unreleased]` as they merge. To cut a
release:

1. In a PR, move those entries under a new `## [X.Y.Z] - YYYY-MM-DD` heading,
   leave `## [Unreleased]` empty above it, and merge.
2. Tag the merge commit on main and push the tag:
   `git tag -a vX.Y.Z -m vX.Y.Z <sha> && git push origin vX.Y.Z`.

The tag runs `.github/workflows/release.yml`: the checks run against the
tagged commit, the tag is checked to be on main, and a GitHub release is
published with that version's changelog section as its notes. The
[cascade](https://github.com/jolt-lang/ci-builds) also tags this repo when it
moves a jolt-lang pin; a tag with no changelog section gets GitHub's generated
notes instead. A tag that fails makes no release. Fix forward and tag the next
version.
