# Changelog

## Unreleased

- A driver's connect failure (`{:jdbc/sql-error true}`) now reaches the caller
  as `java.sql.SQLException`, as every other driver call already does.
- **Behaviour change:** `next.jdbc/execute!` and `execute-one!` honour
  `:return-keys`, so on postgres and SQLite `:return-keys true` on an INSERT
  answers the row, where it used to answer the update count.
- Drivers registered with `:returning? false` can report an `:insert-id` from
  `:execute-any` and `:execute-batch`. Their generated keys are
  `{:GENERATED_KEY n}` through `execute!`, `execute-one!`, `execute-batch!`
  and `insert!`, and a prepared statement's `getGeneratedKeys`.
- `db.jdbc-shim/with-returning` is public. A statement that is not an INSERT,
  UPDATE or DELETE no longer gets RETURNING appended when it is prepared for
  generated keys.
- The `"MySQL"` dialect writes an offset without a limit as
  `LIMIT 18446744073709551615 OFFSET ?`.
- Vendor dispatch in `db.jdbc-shim` now goes through `register-driver!`, so a
  driver in another library can plug in. SQLite and PostgreSQL are registered
  through it, and nothing changes for them. `driver-of`, `returning?` and
  `product-name` read the registry.
- `next.jdbc` keeps `:host`, `:port`, `:user`, `:password` and other keys from
  a `{:dbtype ...}` spec, so postgres works with a next.jdbc-style map, not
  only a URI.
