# Changelog

## Unreleased

- Vendor dispatch in `db.jdbc-shim` now goes through `register-driver!`, so a
  driver in another library can plug in. SQLite and PostgreSQL are registered
  through it, and nothing changes for them. `driver-of`, `returning?` and
  `product-name` read the registry.
