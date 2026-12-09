(ns next.jdbc
  "A next.jdbc compatibility layer for jolt, over jdbc.core — which is
  clojure.jdbc itself, running on the java.sql shim in db.jdbc-shim above the
  native drivers.

  The surface: get-datasource / get-connection, execute! / execute-one! / plan,
  execute-batch! (the upstream contract: one SQL, a seq of parameter groups),
  and with-transaction with its options map. Every operation takes a
  connectable — an open connection, a datasource (a connection borrowed for
  the call and given back after it, next.jdbc's ownership rule; a pooled
  datasource from db.datasource/pooled-datasource keeps it open), or a db-spec. Rows are unqualified lower-cased
  keyword maps — the drivers cannot see table names, so the qualified builders
  upstream defaults to are not reproducible; next.jdbc.result-set's builder
  markers are accepted and ignored.

  A connection is a tagged wrapper (a jolt.host/tagged-table) around a
  jdbc.core connection. It answers (instance? java.sql.Connection _) so
  migratus's do-commands runs SQL through its Connection branch, exposes the
  Connection methods migratus calls, and unwraps to the raw jdbc.core conn for
  queries — all built from jolt core's generic host hooks."
  (:require [db.jdbc]                       ; loads the shim BEFORE jdbc.core compiles
            [db.jdbc-shim :as shim]
            [jdbc.core :as jc]
            [jdbc.proto :as proto]
            [db.datasource :as ds]))

(def ^:private normalize-spec ds/normalize-spec)

(def ^:private conn-tag :next.jdbc/connection)
(def ^:private meta-tag :next.jdbc/dbmeta)

(clojure.core/__register-class-methods! conn-tag
  {"setAutoCommit" (fn [_ _] nil)
   "commit"        (fn [_] nil)
   "rollback"      (fn [_] nil)
   "isClosed"      (fn [self] (boolean (jolt.host/ref-get self :closed)))
   "close"         (fn [self]
                     (when-let [c (jolt.host/ref-get self :close)] (c))
                     (jolt.host/ref-put! self :closed true) nil)
   "getMetaData"   (fn [self]
                     (let [m (jolt.host/tagged-table meta-tag)]
                       (jolt.host/ref-put! m :product (jolt.host/ref-get self :product))
                       m))
   ;; migratus reads the columns of its table through a plain Statement
   ;; (migratus.database/column-names, 1.6.8). The shim connection under the
   ;; wrapper makes it, so it runs on this connection's handle and transaction.
   "createStatement" (fn [self & _]
                       (.createStatement (proto/connection (jolt.host/ref-get self :raw))))})
(clojure.core/__register-class-methods! meta-tag
  {"getDatabaseProductName" (fn [self] (jolt.host/ref-get self :product))})
(clojure.core/__register-instance-check!
  (fn [cn val]
    (if (= cn "java.sql.Connection")
      (and (jolt.host/table? val) (= (jolt.host/ref-get val :jolt/type) conn-tag))
      nil)))

(defn conn-raw
  "Unwrap a next.jdbc connection to the raw jdbc.core conn; pass anything else
  through (a plain jdbc.core conn)."
  [c]
  (if (and (jolt.host/table? c) (= (jolt.host/ref-get c :jolt/type) conn-tag))
    (jolt.host/ref-get c :raw)
    c))

(defn wrap-conn
  "Wrap a raw jdbc.core connection as a tagged next.jdbc connection. The
  jdbc.core value is a reify, so its vendor comes off the SHIM connection
  behind it and close goes through its own Closeable — reading (:vendor raw) /
  (:close raw) off the reify answered nil, which left the product name empty
  and .close a no-op that never closed the driver handle."
  [raw]
  (let [t (jolt.host/tagged-table conn-tag)
        shim-conn (proto/connection raw)]
    (jolt.host/ref-put! t :raw raw)
    (jolt.host/ref-put! t :close (fn [] (.close raw)))
    (jolt.host/ref-put! t :product (shim/product-name shim-conn))
    t))

(defn- shim-of
  "The db.jdbc-shim connection behind a (wrapped or raw) connection."
  [c]
  (proto/connection (conn-raw c)))

(defn get-datasource
  "spec -> datasource (db.datasource). Idempotent on datasources."
  [spec]
  (if (ds/datasource? spec) spec (ds/open-datasource (normalize-spec spec))))

;; A DataSource or Connection that is not one of ours: a caller's own
;; implementation (a reify or proxy, as a test double often is). It is driven
;; through the java.sql interfaces, as next.jdbc drives any JDBC object.
(defn- foreign-datasource? [x]
  (and (not (ds/datasource? x)) (instance? javax.sql.DataSource x)))
(defn- foreign-connection? [x]
  (and (instance? java.sql.Connection x)
       (not (and (jolt.host/table? x) (= (jolt.host/ref-get x :jolt/type) conn-tag)))))

(defn- open-foreign
  "A connection from a foreign DataSource, :read-only applied as next.jdbc's
  get-connection applies it."
  [^javax.sql.DataSource src opts]
  (let [c (.getConnection src)]
    (when (:read-only opts) (.setReadOnly c true))
    c))

(defn get-connection
  "Open a connection from a db-spec or a datasource, or return one that is
  already a wrapped connection (idempotent)."
  ([spec] (get-connection spec {}))
  ([spec opts]
   (cond
     (instance? java.sql.Connection spec) spec
     (ds/datasource? spec) (wrap-conn (ds/acquire spec))
     (foreign-datasource? spec) (open-foreign spec opts)
     :else (wrap-conn (jc/connection (normalize-spec spec))))))

(defn call-with-connection
  "Run f with a wrapped connection for `connectable`. A datasource or a bare
  spec opens a connection OWNED by this call (closed on the way out); an
  existing connection is used as-is and left open."
  [connectable f]
  (cond
    (instance? java.sql.Connection connectable) (f connectable)
    (or (ds/datasource? connectable) (foreign-datasource? connectable)
        (string? connectable) (map? connectable))
    (let [w (get-connection connectable)]
      (try (f w) (finally (.close w))))
    :else (f (wrap-conn connectable))))          ; a raw jdbc.core connection

(defn- sqlvec [q] (if (sequential? q) [(first q) (vec (rest q))] [q []]))
(defn- rows->maps [labels rows]
  (let [ks (mapv keyword labels)]
    (mapv (fn [vs] (zipmap ks vs)) rows)))

(defn- execute-keys
  "shim/execute-any for `q`, honouring :return-keys. A RETURNING driver gets
  the clause appended (when the statement takes one), so the rows come back as
  a result set. Any other driver runs the statement as written, and a positive
  :insert-id in its answer becomes :generated-key."
  [w q opts]
  (let [[sql params] (sqlvec q)
        rk (:return-keys opts)
        conn (shim-of w)]
    (if-not rk
      (shim/execute-any conn sql params)
      (if (shim/returning? conn)
        (shim/execute-any conn (or (shim/with-returning sql rk) sql) params)
        (let [res (shim/execute-any conn sql params)
              id (:insert-id res)]
          (if (and (empty? (:labels res)) id (pos? id))
            (assoc res :generated-key id)
            res))))))

(defn execute!
  "Run a statement ([sql & params] or a string) against a connectable. Answers
  the row maps when the statement returns a result set, and
  [{:next.jdbc/update-count n}] otherwise, the upstream shape. With
  :return-keys the generated keys come back as rows: on a RETURNING driver the
  statement gets RETURNING * (or RETURNING the names, for a vector), on any
  other one [{:GENERATED_KEY id}] when the statement made an id."
  ([connectable q] (execute! connectable q {}))
  ([connectable q opts]
   (call-with-connection connectable
     (fn [w]
       (let [{:keys [labels rows count generated-key]} (execute-keys w q opts)]
         (cond
           (seq labels) (rows->maps labels rows)
           generated-key [{:GENERATED_KEY generated-key}]
           :else [{:next.jdbc/update-count count}]))))))

(defn execute-one!
  "Like execute!, but answers the FIRST row map (nil when the result set is
  empty), or {:next.jdbc/update-count n} for a statement with no result set.
  :return-keys is read as in execute!."
  ([connectable q] (execute-one! connectable q {}))
  ([connectable q opts]
   (call-with-connection connectable
     (fn [w]
       (let [{:keys [labels rows count generated-key]} (execute-keys w q opts)]
         (cond
           (seq labels) (when-let [r (first rows)] (zipmap (mapv keyword labels) r))
           generated-key {:GENERATED_KEY generated-key}
           :else {:next.jdbc/update-count count}))))))

(defn plan
  "A reducible over the rows of `q`, streamed: rows are produced as the reduce
  asks for them and none are kept after the reducing fn has seen them. A
  reduced value stops the query early, and however the reduce ends (finished,
  reduced or thrown) the statement is released, along with the connection
  when plan opened it from a datasource or spec. Rows are plain unqualified
  keyword maps.

  :fetch-size is how many rows postgres fetches at a time (default 1000).
  sqlite steps one row at a time and ignores it. On postgres inside a
  transaction a query runs through a cursor, so the reducing fn may use the
  same connection; outside one, or for a statement a cursor cannot hold
  (INSERT ... RETURNING), the connection is busy until the reduce ends."
  ([connectable q] (plan connectable q {}))
  ([connectable q opts]
   (reify clojure.lang.IReduceInit
     (reduce [_ f init]
       (call-with-connection connectable
         (fn [w]
           (let [[sql params] (sqlvec q)]
             (shim/reduce-rows (shim-of w) sql params opts
                               (fn [labels]
                                 (let [ks (mapv keyword labels)]
                                   (fn [acc vs] (f acc (zipmap ks vs)))))
                               init))))))))

(defn- update-count-of [w sql params]
  (:count (shim/execute-any (shim-of w) sql params)))

(defn execute-batch!
  "The upstream contract: one SQL statement run across `param-groups` (a seq of
  parameter vectors) inside the current transaction, answering the per-group
  update counts. The 2-arity also keeps this library's original migratus shape
  — a seq of SQL strings run in order — which predates the upstream contract
  here; param-groups used to be accepted and silently DISCARDED, which is the
  bug this replaces.

  The statement is compiled once for the whole batch (pipelined on postgres
  with libpq 14+), and outside a transaction it runs in one, so it lands whole
  or not at all. {:return-generated-keys true} answers the rows of a RETURNING
  clause in the sql instead of the counts."
  ([connectable sqls]
   (if (and (sequential? sqls) (every? string? sqls))
     (call-with-connection connectable
       (fn [w] (mapv (fn [s] (update-count-of w s [])) sqls)))
     (throw (ex-info "execute-batch!: expected a seq of SQL strings, or (execute-batch! conn sql param-groups)"
                     {:arg sqls}))))
  ([connectable sql param-groups] (execute-batch! connectable sql param-groups {}))
  ([connectable sql param-groups opts]
   (when (sequential? sql)
     (throw (ex-info "execute-batch!: sql must be a single statement; param groups carry the rows"
                     {:sql sql})))
   (call-with-connection connectable
     (fn [w]
       (let [res (shim/execute-batch (shim-of w) sql (mapv vec param-groups))]
         (cond
           (and (:return-generated-keys opts) (every? (comp empty? :labels) res))
           ;; no result sets: a driver without RETURNING reports an id per group
           (into [] (comp (keep :insert-id) (filter pos?)
                          (map (fn [id] {:GENERATED_KEY id})))
                 res)
           (:return-generated-keys opts)
           (into [] (mapcat (fn [{:keys [labels rows]}] (rows->maps labels rows))) res)
           :else (mapv :count res)))))))

(declare transact-own)

(def ^:private isolation-levels
  {:none 0 :read-uncommitted 1 :read-committed 2 :repeatable-read 4 :serializable 8})

(defn- foreign-transact
  "next.jdbc's transaction over a foreign java.sql.Connection: set the
  isolation and read-only asked for, turn autocommit off, commit (or roll back
  on :rollback-only or a throw), then put back what was there."
  [^java.sql.Connection con f opts]
  (let [iso (:isolation opts)
        ro (:read-only opts)
        old-ac (.getAutoCommit con)
        old-iso (.getTransactionIsolation con)
        old-ro (.isReadOnly con)]
    (when iso (.setTransactionIsolation con (isolation-levels iso)))
    (when ro (.setReadOnly con true))
    (.setAutoCommit con false)
    (try
      (let [r (f con)]
        (if (:rollback-only opts) (.rollback con) (.commit con))
        r)
      (catch Throwable t
        (try (.rollback con)
             (catch Throwable rb
               (throw (ex-info (str "Unable to rollback transaction (" (ex-message rb)
                                    "), while handling: " (ex-message t))
                               {:rollback rb :handling t}))))
        (throw t))
      (finally
        (.setAutoCommit con old-ac)
        (when iso (.setTransactionIsolation con old-iso))
        (when ro (.setReadOnly con old-ro))))))

(defn transact*
  "Run (f tx-connection) in a transaction on the connectable. Options:
  :isolation (a next.jdbc keyword, becomes clojure.jdbc's :isolation-level),
  :read-only, :rollback-only. Nested calls become savepoints (jdbc.core)."
  [connectable f opts]
  (cond
    (foreign-datasource? connectable)
    (let [con (open-foreign connectable opts)]
      (try (foreign-transact con f opts) (finally (.close con))))
    (foreign-connection? connectable) (foreign-transact connectable f opts)
    :else (transact-own connectable f opts)))

(defn transact
  "Run (f tx-connection) in a transaction on the transactable, as next.jdbc's
  transact does. opts as transact*."
  ([transactable f] (transact* transactable f {}))
  ([transactable f opts] (transact* transactable f (or opts {}))))

(defn- transact-own [connectable f opts]
  (call-with-connection connectable
    (fn [w]
      (jc/atomic-apply
       (conn-raw w)
       (fn [raw]
         (when (:rollback-only opts) (jc/set-rollback! raw))
         (f (wrap-conn raw)))
       (cond-> {}
         (:isolation opts) (assoc :isolation-level (:isolation opts))
         (contains? opts :read-only) (assoc :read-only (:read-only opts)))))))

(defmacro with-transaction
  "(with-transaction [t-con connectable opts?] body...) — run body in a
  transaction. The connectable may be a connection, a datasource (a connection
  is opened for the transaction and closed after), or a spec.

  Refs are fully qualified because jolt's syntax-quote does not resolve ns
  aliases (see jolt-9av)."
  [binding & body]
  (let [sym (first binding) connectable (second binding) opts (nth binding 2 nil)]
    `(next.jdbc/transact* ~connectable (fn [~sym] ~@body) ~opts)))
