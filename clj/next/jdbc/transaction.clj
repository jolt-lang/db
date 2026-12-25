(ns next.jdbc.transaction
  "next.jdbc.transaction knobs. migratus binds *nested-tx* to control nested
  transaction behavior; jdbc.core handles nesting with savepoints, so it only
  matters to transactions on a caller's own java.sql.Connection.")

(def ^:dynamic *nested-tx* :allow)
