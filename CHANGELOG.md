# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.7.3] - 2027-01-02

### Fixed

- Construct `java.sql.BatchUpdateException` with the standard 4-argument `(msg, state, code, int[])` constructor matching JDK 21 and Jolt 0.8.38+.
- Split `ManagedPool` (`metrics`, `pool-name`, `closed?`, `suspended?`, `suspend!`, `resume!`) from `Pool` so pre-0.7.0 `Pool` implementations inherit the `Object` defaults without hitting `AbstractMethodError` under JVM-parity protocol dispatch.

## [0.7.0] - 2026-12-24

### Changed (breaking)

- Pool options are renamed to HikariCP's, as hikari-cp spells them: `:max-size`
  → `:maximum-pool-size`, `:acquire-timeout-ms` → `:connection-timeout`,
  `:max-idle-ms` → `:idle-timeout`, `:max-lifetime-ms` → `:max-lifetime`,
  `:init-sql` → `:connection-init-sql`. The old names are refused with the new
  one in the message rather than ignored, and so are unknown ones (a `:pool-fn`
  is handed those) and a `:validate-after-ms` of nil. `:idle-timeout 0` and
  `:max-lifetime 0` mean never, as in HikariCP. `stats` carries `:pool-name`,
  `:minimum-idle`, `:validating`, `:waiting`, `:suspended` and `:closed`, and
  `:max-size` is now `:maximum-pool-size`.
- A liveness check by `:connection-test-query` or the driver's `:valid?` runs on
  its own thread, and a borrower waits for it at most `:validation-timeout`.

### Added

- `:minimum-idle` and a housekeeper thread. With `:minimum-idle` above 0 the
  pool opens that many connections at start and keeps that many idle beside the
  borrowed ones, up to `:maximum-pool-size`; the housekeeper
  retires connections past `:max-lifetime` and idle ones past `:idle-timeout`
  down to `:minimum-idle` (long lifetimes are spread by up to 2.5%), re-checks
  idle connections after `:keepalive-time`, tops the pool back up when
  connections are lost, and reports leaks. `:housekeeping-period-ms` sets how
  often it looks (default 30000). A default pool still opens nothing until the
  first borrow, and the thread stops when the pool is empty.
- `:leak-detection-threshold` and `:on-leak`: a connection still borrowed after
  the threshold is reported, again every threshold until it comes back, with
  the pool's name, the thread, the time held and the call chain that reached
  `acquire`. The default sink prints to `*err*`.
- `:pool-name`, `:validation-timeout`, `:keepalive-time`,
  `:allow-pool-suspension`, `:metrics-tracker` (a `(fn [event info])` hook) and
  `db.pool/metrics`, `suspend!`, `resume!`, `suspended?`, `closed?`,
  `pool-name`.
- Datasource options for the connections a pooled datasource hands out:
  `:auto-commit`, `:read-only`, `:transaction-isolation` (keyword, int or JDBC
  constant name) and `:connection-test-query`.
- `db.datasource/closed?`, `running?`, `suspended?`, `suspend!`, `resume!`,
  `metrics` and `pool-name`.
- `next.jdbc/transact`, upstream's public function next to `with-transaction`.
- A `javax.sql.DataSource` or `java.sql.Connection` that isn't one of this
  library's (a caller's `reify` or `proxy`, as test doubles often are) works
  with `get-datasource`, `get-connection`, `transact` and `with-transaction`.
  The transaction runs through the Connection interface as next.jdbc's does,
  `*nested-tx*` included. These used to fail with "No implementation of method:
  :connection of protocol jdbc.proto/IConnection". `execute!` and `plan` still
  need one of this library's connections.
- `next.jdbc/get-connection` takes upstream's options map: `:read-only` and
  `:auto-commit`.
- The test run exits without waiting out the agent pool's 60 s keep-alive.

## [0.6.1] - 2026-12-10

### Changed

- time is pinned to v0.0.21.

## [0.6.0] - 2026-12-09


- `next.jdbc/plan` streams instead of reading the whole result first. SQLite
  steps the statement per row. PostgreSQL uses a cursor fetched `:fetch-size`
  rows at a time (default 1000) inside a transaction, and single-row or
  chunked mode outside one. `reduced` stops the query early, and an early stop
  or a throw releases the statement and leaves the connection usable.
  Drivers opt in with the new optional `:reduce-rows` registry key; one
  without it is reduced over its materialised result as before.
- Connection pooling. `db.datasource/pooled-datasource` keeps up to `:max-size`
  connections open and lends them out; closing a borrowed connection returns
  it, rolled back if it was left in a transaction. `:init-sql` and `:init` run
  once per physical connection, for PRAGMAs and session `SET`s. On a SQLite
  file a next.jdbc read through a datasource drops from ~110 µs to ~40 µs, and
  postgres no longer connects and authenticates per operation.
- `db.pool` holds the `Connector` and `Pool` protocols the pool is built from,
  and `fixed-pool`, so other libraries can pool their own databases or plug in
  their own pool. Drivers get optional `:valid?`, `:in-transaction?` and
  `:max-pool-size` registry keys.
- A closed connection throws `SQLException` when used. It used to hand its
  freed driver handle to the driver.
- `(jdbc.core/connection ds)` works on a datasource: it dispatches as
  `javax.sql.DataSource`, and `getConnection` answers a `java.sql.Connection`.
- clojure.jdbc is at v0.9.4, whose `fetch`, `execute!`, `insert!`,
  `update!` and `delete!` close the connection they open from a datasource or
  spec. They used to leave it open, which leaked a native connection per call
  and would drain a pool.
- `db.datasource/normalize-spec` is public, and `open-datasource` accepts a
  next.jdbc db-spec.

## [0.5.2] - 2026-12-01


- A driver can report a failure's SQLState and vendor error code: with
  `:jdbc/sql-state` and `:jdbc/error-code` next to `:jdbc/sql-error` in its
  ex-data, `getSQLState` and `getErrorCode` answer them on `SQLException` and
  `BatchUpdateException`. A driver that sends neither gets nil and 0, as before.
  Needs jolt v0.8.26 or later when a driver sends them.

## [0.5.1] - 2026-12-01

### Changed

- time is pinned to v0.0.20.

## [0.5.0] - 2026-12-01


- `setTransactionIsolation` reaches the database. On PostgreSQL the level is
  sent with `SET TRANSACTION` (inside a transaction) and `SET SESSION
  CHARACTERISTICS`, and `getTransactionIsolation` asks the server. On SQLite
  READ UNCOMMITTED sets `PRAGMA read_uncommitted`, and READ COMMITTED and
  REPEATABLE READ run as SERIALIZABLE, as the xerial driver does. A level
  outside the four throws `SQLException`. Drivers plug in through the optional
  `:set-isolation!` and `:get-isolation` registry keys.
- **Behaviour change:** a driver's connect failure (`{:jdbc/sql-error true}`)
  now reaches the caller as `java.sql.SQLException`, as every other driver call
  already does. This applies to SQLite and PostgreSQL too, so a caller that
  caught the driver's own exception type on connect has to catch
  `SQLException`.
- **Behaviour change:** `next.jdbc/execute!` and `execute-one!` honour
  `:return-keys`, so on postgres and SQLite `:return-keys true` on INSERT, UPDATE or DELETE
  answers the row, where it used to answer the update count.
- next.jdbc map specs now carry `:read-only`, `:isolation-level` and `:schema`
  through to clojure.jdbc, so `setReadOnly`, `setTransactionIsolation` and
  `setSchema` are applied. On PostgreSQL `setSchema` sends `SET search_path`.
- A connection string for a scheme nobody registered (`mysql://...` without
  its driver required) is refused with a message that names only the scheme,
  where it used to fall through to SQLite and echo the whole string. The
  PostgreSQL uri built from a map percent-encodes the user and password, and a
  `RETURNING` is kept for statements led by a comment or by `WITH ... INSERT`.
- Drivers registered with `:returning? false` can report an `:insert-id` from
  `:execute-any` and `:execute-batch`. Their generated keys are
  `{:GENERATED_KEY n}` through `execute!`, `execute-one!`, `execute-batch!`
  and `insert!`, and a prepared statement's `getGeneratedKeys`.
- `db.jdbc-shim/with-returning` is public. A statement that is not an INSERT,
  UPDATE or DELETE no longer gets RETURNING appended when it is prepared for
  generated keys. A `; -- comment` after the statement is cut before `RETURNING`
  goes on, and a statement with a second one after the `;` is left alone.
  Inside `'...'`, `"..."` and backticks a backslash is a literal and a doubled
  quote continues the string, except in a PostgreSQL `E'...'` string. A
  `$tag$ ... $tag$` body is skipped whole, and a `$1` parameter is not one.
- The `"MySQL"` dialect writes an offset without a limit as
  `LIMIT 18446744073709551615 OFFSET ?`.
- Vendor dispatch in `db.jdbc-shim` now goes through `register-driver!`, so a
  driver in another library can plug in. SQLite and PostgreSQL are registered
  through it, and nothing changes for them. `driver-of`, `returning?` and
  `product-name` read the registry.
- `next.jdbc` keeps `:host`, `:port`, `:user`, `:password` and other keys from
  a `{:dbtype ...}` spec, so postgres works with a next.jdbc-style map, not
  only a URI.

## [0.4.14] - 2026-11-30

### Fixed

- The next.jdbc connection answers `createStatement`, forwarding the call to
  the shim connection beneath it, so the statement runs on the same handle and
  inside the same transaction. Migratus 1.6.8 reads the columns of its
  migration table through it and failed with "No matching field found:
  createStatement".

### Changed

- The migratus example points at migratus 1.6.9.

## [0.4.13] - 2026-11-26

### Changed

- time is pinned to v0.0.19.

## [0.4.12] - 2026-11-17

### Changed

- time is pinned to v0.0.18 (#33), which returns a `ZoneOffset` from `ZoneId/of` for offset ids and fixes `normalized` and `isFixedOffset` on fixed zones.

## [0.4.11] - 2026-11-17

### Fixed

- The sqlite calls that can wait (`sqlite3_step`, prepare, open and close) are
  bound as `:blocking`. A thread sitting on the disk, a long query or another
  connection's lock kept the collector from running, so every other allocating
  thread stalled with it. Strings go in as allocated pointers. This costs
  about 130 ns per stepped row on an in-memory database.

## [0.4.10] - 2026-11-17

### Fixed

- The libpq calls that wait on the server are bound as `:blocking` and take
  their strings as allocated pointers, freed after the call. A thread waiting
  inside `PQexecParams` used to keep the collector from running until the
  query answered, which stalled every other thread that needed a collection.

## [0.4.9] - 2026-11-17

### Changed

- time is pinned to v0.0.17.

## [0.4.8] - 2026-11-14

### Changed

- `execute-batch!` and `PreparedStatement.executeBatch` prepare the statement
  once instead of running each parameter group as its own statement. SQLite
  compiles once and rebinds per group. PostgreSQL prepares once and pipelines
  the executions on libpq 14 or later, and falls back to `PQexecPrepared` per
  group on older libpq.
- Outside a transaction a batch runs in one of its own, so it is atomic and
  SQLite syncs once instead of per row. A raw `BEGIN` is joined, not nested.
- `insert-multi!` with `:batch` writes multi-row INSERTs sized to the
  parameter limit and runs the full-size ones as one prepared batch.
  `getGeneratedKeys` after `executeBatch` returns every group's RETURNING
  rows.

## [0.4.7] - 2026-11-14

### Added

- `next.jdbc.sql.builder`, with upstream's builders and options (`:table-fn`,
  `:column-fn`, aliased `:columns`, `:suffix` and validation), plus
  `insert-multi!` and `aggregate-by-keys`.

### Changed

- `insert!` goes through the builder, so it takes the same options.
- `:top`, `:limit`, `:offset` and `:fetch` all become LIMIT and OFFSET, since
  neither SQLite nor PostgreSQL takes TOP and SQLite has no FETCH or bare
  OFFSET. The connection's product name decides the one case that differs, an
  OFFSET with no row limit.

## [0.4.6] - 2026-11-14

### Added

- `next.jdbc.sql/update!`, `find-by-keys` and `get-by-id`. Where clauses are a
  column to value map or `[sql & params]`, and `find-by-keys` supports `:all`
  plus `:columns`, `:order-by`, `:limit` and `:offset`. An OFFSET without a
  LIMIT emits `LIMIT -1` on SQLite, which needs one, and nothing on
  PostgreSQL, which rejects it.

## [0.4.5] - 2026-11-14

### Added

- `next.jdbc.sql/delete!` takes a column to value map as the where clause and
  answers `{:next.jdbc/update-count n}`, matching upstream.

### Changed

- time is pinned to v0.0.16, which keeps `jolt build --tree-shake` working for
  apps that require `jolt.time.fmt` (jolt-lang/time#28). time now needs jolt
  v0.8.24 or newer.

### Fixed

- `next.jdbc.sql` `query`, `insert!` and `delete!` accept datasources and
  db-specs, opening and closing a connection per call as `execute!` does. They
  used to fail with a missing `IConnection` implementation (#25).

## [0.4.4] - 2026-11-09

### Changed

- time is pinned to v0.0.15, which has Locale display names and `OffsetTime` field access. There is no API change here.

## [0.4.3] - 2026-11-09

### Fixed

- `:returning` column lists are honoured. clojure.jdbc passes the column names
  to `prepareStatement` as a `String[]`, which isn't `sequential?`, so the list
  was dropped and `insert!` gave back the update count. Any array is accepted
  now.
- A `:vendor`/`:name` dbspec on SQLite no longer reaches the driver as
  `//127.0.0.1/<name>` and gets opened as a path. A local host and port are
  stripped.
- `next.jdbc.sql/insert!` returns the generated keys (the inserted row) like
  next.jdbc does, or an update-count map with `{:return-keys false}`, which is
  what migratus passes.

### Changed

- time is pinned to v0.0.13. v0.0.11's `locale_data` ns docstring has unescaped
  quotes, which jolt after 0.8.24 refuses as a malformed ns form.
- The README documents migratus's dependencies: its next.jdbc is excluded and
  tools.logging is overridden with jolt-lang/logging, because the Maven
  tools.logging finds no implementation and fails at load.

## [0.4.2] - 2026-10-15

### Changed

- time is pinned to v0.0.11 (#20).

## [0.4.1] - 2026-10-01

### Added

- sqlite loads on Windows (#19). The native declarations now have a `:windows`
  key naming the official, MSYS2 and System32 DLLs.
- The `java.sql` classes `db.jdbc-shim` provides are declared (#17), so a jolt
  that reads the declarations can autoload the shim for a project that depends
  on db and nothing else. Older jolt ignores the key, so `db.jdbc` is still
  required before `jdbc.core` there.

### Fixed

- The clojure.jdbc pin no longer carries an empty file named `mem:`, which
  Windows can't check out, so a project depending on this library can be
  fetched there.

### Changed

- time is pinned to the sha that declares its `java.time` classes. On jolt
  main, which resolves host classes by declaration, the old pin failed with
  "No dependency provides Locale" on the first insert.

## [0.4.0] - 2026-09-01

Two breaking changes for consumers.

### `ffi/write` argument order (#14)

jolt 0.8.0 reversed `ffi/write`'s value and offset arguments; the drivers here moved with it. `deps.edn` declares `:jolt/min-version "0.8.0"` so an older runtime refuses to run rather than writing to the wrong place — both spellings are integers, so the mistake is otherwise silent.

### clojure.jdbc replaces the reimplementation (#12, #15)

`jdbc.core` is now the published clojure.jdbc running on the `java.sql` shim in `db.jdbc-shim`, rather than a reimplementation of that API here.

**Non-standard helpers are gone.** `jdbc/last-insert-id` in particular: clojure.jdbc has no such function, and the generated key comes back from the insert itself.

```clojure
;; before
(jdbc/execute! conn (sql/format {:insert-into :t :values [{:name n}]}))
(jdbc/last-insert-id conn)

;; after
(:id (first (jdbc/insert! conn :t {:name n} {:returning true})))
```

**Require `db.jdbc` once before `jdbc.core`**, and before anything else that pulls it in — clojure.jdbc's namespaces resolve the `java.sql` constants as they compile.

### #15: the java.sql surface clojure.jdbc actually reaches for

Running upstream's own test suite against the shim for the first time turned up five gaps. That suite previously could not load at all; it now passes whole — **25 tests, 78 assertions, 0 failures**.

- `DriverManager/getConnection` is served, which is where clojure.jdbc's `dbspec->connection` ends.
- `Class/forName` resolves the two driver classnames this library backs, so `{:classname "org.sqlite.JDBC"}` specs work.
- Default transaction isolation is the driver's: sqlite answers `SERIALIZABLE`, postgres `READ_COMMITTED`. Both previously reported `READ_COMMITTED`.
- `executeBatch` raises `BatchUpdateException`, the class the JVM throws.
- `PreparedStatement` answers `getConnection`.

The last needed the class hierarchy too: `jdbc.impl` imports the class and extends protocols to the bare `PreparedStatement`, and an extension written against a simple name is filed under the extending namespace unless jolt models the class — so the arm silently never fired and `(jdbc/fetch conn stmt)` failed with `No method fetch in jdbc.proto/IFetch`.

Verified against the released jolt v0.8.0: upstream's suite, this library's own suite, and `examples/ring-app` end to end over the wire.

## [0.3.0] - 2026-08-23

### Added

- next.jdbc verbs from upstream: `execute-one!` and `plan` (a reducible, though
  the drivers are eager, so the value is the calling convention).
- `get-datasource` and `db.datasource`, with an explicit open, acquire,
  release and close lifecycle. It is a factory, not a pool. Every verb takes a
  connection, a datasource or a spec, and opens one per call when it isn't
  given a connection.
- `with-transaction` takes the options map (`:isolation`, `:read-only`,
  `:rollback-only`) and a datasource.
- PostgreSQL typed columns are normalized: uuid columns read as uuids, numeric
  as bigdec, date, time, timestamp and timestamptz as `java.time` values, and
  arrays of the common element types as vectors. A vector parameter binds as an
  array literal for the `?::text[]` shape. A value that can't be parsed, such
  as PostgreSQL's `'infinity'`, keeps its text form instead of throwing.
- The shim has `execute-any`, which runs a statement once and reports the
  labels and rows or the update count. On SQLite the count is a
  `total_changes` delta, because `changes()` reads stale after DDL.

### Changed

- `execute-batch!` follows the real contract, one SQL across a seq of
  parameter groups with a count per group. It used to take the second argument
  as a list of statements and silently discard parameter groups. The original
  migratus shape survives on the 2-arity.
- `execute!` answers the upstream shape: rows for a result set, otherwise
  `[{:next.jdbc/update-count n}]`.
- clojure.jdbc is bumped to 9fc25d6, which has the SQLite-only `:jolt` alias
  and the postgres and hikari-cp test carve-out.

### Fixed

- `(:vendor raw)` and `(:close raw)` read nil off the `jdbc.core` reify, so
  `getDatabaseProductName` answered "" and `.close` never closed the driver
  handle.

## [0.2.0] - 2026-08-11

`jdbc.core` is now the real [clojure.jdbc](https://github.com/yogthos/clojure.jdbc), not a reimplementation of it.

This library supplies the `java.sql` surface clojure.jdbc drives (`db.jdbc-shim`) over the native libsqlite3 and libpq bindings, and pulls clojure.jdbc itself in as a dependency. Its documentation and semantics apply as written, and there is no second implementation here to drift from it.

### Upgrading

**Require `db.jdbc` once before `jdbc.core`**, and before anything else that pulls it in. It registers the shim, which clojure.jdbc's namespaces resolve against as they compile, and points connection construction at the native drivers instead of `DriverManager`.

```clojure
(require '[db.jdbc])
(require '[jdbc.core :as jdbc])
```

**`insert!` returns one result per row** rather than a bare id: a seq of generated keys where the driver has them, of update counts where it does not. Generated keys come back through `RETURNING`, so ask for them explicitly.

```clojure
(jdbc/insert! conn :p {:name "ada"})                     ; -> (1)
(jdbc/insert! conn :p {:name "ada"} {:returning true})   ; -> ({:id 1 :name "ada"})
```

**`last-insert-id` is gone.** It was ours, not clojure.jdbc's. Use `{:returning ...}`.

**jolt v0.7.3 or newer is required.** The shim needs three host fixes from that release — `with-open` on a `reify`, a parenthesised `(Class/FIELD)` reading the field, and a protocol extended to a library-declared class dispatching at all. On an older jolt this fails at load or at the first connection.

### What you gain

The full clojure.jdbc surface, including `prepared-statement`, `fetch-lazy` and cursors, the `:identifiers` and `:as-rows?` result options, `:returning`, and the isolation-level and read-only connection options. Anything its docs describe now works here, because it is the same code.

`next.jdbc` is unchanged and still sits on top, so migratus keeps working.

### Changes

- #12 Use the real clojure.jdbc instead of reimplementing it

## [0.1.3] - 2026-08-11

Tree shaking works again for programs that use this library. Reported and diagnosed by @sundbp, who also wrote the original change in #10.

### The problem

`jdbc.core` reached the postgres driver through `(resolve (symbol "db.pg" n))` behind a runtime `require`. A reachable call to `resolve` stops jolt from building a sound whole-program call graph, so `jolt build --tree-shake` skipped shaking entirely for any program that loaded `jdbc.core`, including sqlite-only ones. A runtime `require` is also the wrong dependency edge for an AOT binary, which has no source roots to load `db.pg` from later.

Both `jdbc.core` and `db.jdbc-shim` now require `db.pg` statically and call it directly.

```
before:  jolt build: tree-shake skipped (reachable code resolves vars at runtime)
after:   jolt build: tree-shake kept 341 of 766 defs (core 242/661)
```

### A sqlite-only app still does not need libpq

Loading `db.pg` only declares the FFI bindings; `ffi/defcfn` resolves a symbol on first call, so a program that never opens a postgres connection never touches the library. Checked directly rather than assumed: a project whose `deps.edn` points `:jolt/native` at a libpq that does not exist builds, tree-shakes, runs and returns rows.

### Upgrading

No API or behaviour change. This is a build-time fix.

Verified against **jolt v0.7.3**, which is also the first release carrying the three host fixes from jolt-lang/jolt#585 that the `java.sql` shim depends on. The suite passes on sqlite and postgres 16.

### Changes

- #11 Require db.pg statically so tree shaking can proceed, adopting #10 by @sundbp

## [0.1.2] - 2026-08-11

Groundwork for running the real [clojure.jdbc](https://github.com/yogthos/clojure.jdbc) on jolt instead of reimplementing its API here. Nothing is switched over yet and the `jdbc.core` API is unchanged, so this is a no-op for existing code.

### Ordered row access

A JDBC `ResultSet` is read by column index and `ResultSetMetaData` reports labels by index, but both drivers returned keyword-keyed maps with column order already lost. `db.sqlite/query-raw` and `db.pg/all-raw` now return `{:labels [...] :rows [[v ...]]}`, and `query` and `all` build their maps from that, so the map-shaped API is untouched.

### The ? rewriter moved into db.pg

Rewriting JDBC `?` placeholders to `$N` moved from `jdbc.core` into `db.pg`, which is where it belongs, and `db.pg/run` applies it so every caller gets it rather than each one remembering to. Its lexer table moved with it and still runs in the sqlite-only build.

### The java.sql shim, present but unwired

`db.jdbc-shim` and `db.jdbc` are the `java.sql` surface clojure.jdbc drives — Connection, Statement, PreparedStatement, ResultSet, ResultSetMetaData, DatabaseMetaData and Savepoint — over the native drivers.

They are deliberately not in use. While this repo still ships its own `clj/jdbc/core.clj`, that copy shadows the dependency on the classpath, so `db.jdbc` resolves to ours rather than to clojure.jdbc. Removing it is the switchover, and it lands with the test-suite migration in a later release.

For what it is worth, the shim already works: with the three host fixes in jolt-lang/jolt#585, the published clojure.jdbc runs unmodified against native sqlite through it, including generated keys, transactions, nested savepoints and column-ordered `as-rows?` results. The switchover is gated on a jolt release carrying those fixes, since CI installs jolt from its latest release.

### Changes

- #9 Groundwork for running the real clojure.jdbc on a java.sql shim

## [0.1.1] - 2026-08-11

Two fixes on the postgres side, both found while reviewing v0.1.0.

### Affected rows are reported on postgres

`execute!`, `update!` and `delete!` now return the number of rows they affected, read from `PQcmdTuples`. `execute!` had always promised rows affected and sqlite had always delivered it, but postgres returned `nil` from all three, so anything branching on the count silently saw nothing. Commands that carry no count, DDL among them, give 0, which is what `sqlite3_changes` reports for those too.

If you are upgrading, this is the one outward change: a `nil` becomes a number, and postgres now matches what sqlite already did.

### Placeholders are no longer miscounted

Rewriting JDBC `?` placeholders to `$N` only skipped single-quoted literals, so a `?` in a comment, a quoted identifier or a dollar-quoted body was rewritten and, worse, consumed a parameter number, shifting every later placeholder. Both triggers are ordinary things to write in a migration: a prose comment ending in a question mark, or a plpgsql body in dollar quotes.

```
before:  select /* ? */ ? as c   ->  select /* $1 */ $2 as c    ($2 with one parameter)
after:   select /* ? */ ? as c   ->  select /* ? */ $1 as c
```

The scanner now skips string literals, quoted identifiers, line and block comments including the nesting postgres allows, dollar-quoted bodies with or without a tag, and `E` escape strings. A `$` inside an identifier is left alone, since postgres allows it there and `a$b$c` is one name rather than a dollar quote.

### Placeholder rewriting is linear

It rebuilt the statement one character at a time, copying the accumulator on every character, so cost grew with the square of the length.

| sql chars | before | after |
|---|---|---|
| 500,000 | 19,343 ms | 146 ms |

Cost per character is now flat from 125KB through 2MB.

### Changes

- #8 Report affected rows on postgres, and rewrite placeholders in linear time

## [0.1.0] - 2026-08-11

Database errors are now catchable as `java.sql.SQLException` on both backends, and byte arrays round-trip as SQLite blobs and postgres `bytea`.

### Catchable SQL errors

Errors carry `:jdbc/sql-error` in their `ex-data` and satisfy `(catch java.sql.SQLException ...)`. That is the contract migratus depends on: its `table-exists?` probe catches `SQLException` to decide whether it still needs to create `schema_migrations`, and on a fresh database that probe used to escape instead of letting migratus bootstrap.

### Binary values

A byte array parameter binds as a `blob` or `bytea`, and those columns read back as byte arrays. The bytes round-trip exactly, so embedded NULs, non-UTF-8 bytes and empty payloads all survive.

```clojure
(jdbc/execute! conn "create table doc (id integer primary key, body blob)")
(jdbc/insert! conn :doc {:body (byte-array [0 255 65])})
(:body (jdbc/fetch-one conn "select body from doc"))   ; -> byte array
```

On postgres a byte array is sent in binary with its Oid given as `bytea`, so the parameter carries its own type rather than depending on the statement offering a `bytea` column for the server to infer one from. Reads still come back in text format and handle both `bytea_output` encodings, hex and escape.

### Upgrading

One behavior change to be aware of: a bare `select ?` with a byte array parameter now returns a byte array, where it previously returned the literal `\x...` string the driver had sent. Binding a byte array against a non-`bytea` column is unaffected; text columns store the same value as before, and types like `integer` or `json` errored before and error now, with a clearer message.

### Changes

- #5 Make SQLite errors catchable and support BLOB values, thanks to @sundbp
- #6 Give postgres the same SQL error and binary value behavior as sqlite
- #7 Bind postgres byte arrays in binary with an explicit bytea Oid

## [0.0.2] - 2026-07-30

### Fixed

- `pgfn` is declared before `connection` uses it. JVM Clojure resolves a
  symbol when it analyzes the form, and jolt now reports an unresolved symbol
  at compile time like Clojure does, which broke every build that loaded
  `jdbc.core`.

## [0.0.1] - 2026-06-22

First tagged release. Reference as a jolt git dependency via deps.edn with :git/url and this commit's SHA.
