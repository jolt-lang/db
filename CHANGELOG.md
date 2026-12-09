# Changelog

## Unreleased

- `next.jdbc/transact` exists, as upstream's public function next to
  `transact*` and `with-transaction`.
- A `javax.sql.DataSource` or `java.sql.Connection` that isn't one of this
  library's (a caller's `reify` or `proxy`, as test doubles often are) works
  with `get-connection`, `transact` and `with-transaction`. The transaction
  runs through the Connection interface as next.jdbc's does: isolation and
  read-only set and restored, autocommit off, commit or rollback, and a
  connection opened from the DataSource closed after. These used to fail with
  "No implementation of method: :connection of protocol jdbc.proto/IConnection".

## v0.6.0 (2026-12-09)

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

## v0.5.2 (2026-12-01)

- A driver can report a failure's SQLState and vendor error code: with
  `:jdbc/sql-state` and `:jdbc/error-code` next to `:jdbc/sql-error` in its
  ex-data, `getSQLState` and `getErrorCode` answer them on `SQLException` and
  `BatchUpdateException`. A driver that sends neither gets nil and 0, as before.
  Needs jolt v0.8.26 or later when a driver sends them.

## v0.5.0 (2026-12-01)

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
