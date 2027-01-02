(ns db.jdbc-shim
  "The java.sql surface clojure.jdbc drives, over the native drivers in db.sqlite
  and db.pg, so the real clojure.jdbc runs on jolt unchanged rather than being
  reimplemented here. Registered through jolt's host-shim hooks
  (__register-class-statics! / __register-class-methods! /
  __register-instance-check!), the same way jolt-lang/http-client stands in for
  java.net.URL so clj-http-lite runs as published.

  Load order matters: clojure.jdbc's namespaces resolve the java.sql constants when
  they compile, so this namespace has to load before jdbc.core. Requiring db.jdbc
  does that in the right order.

  Shim objects are host tagged-tables whose fields are read and written with
  jolt.host/ref-get and ref-put!. Only the surface clojure.jdbc actually touches is
  implemented; anything else is deliberately absent so a gap shows up as a missing
  method rather than as a silently wrong answer."
  (:require [clojure.string :as str]
            [db.sqlite :as sqlite]
            [db.pg :as pg]))

;; --- java.sql constants ------------------------------------------------------
;; jdbc.constants maps its keyword options onto these, so they have to read as the
;; same ints the JVM uses: a caller who passes :serializable through to
;; setTransactionIsolation gets 8 either way.

(clojure.core/__register-class-statics! "java.sql.ResultSet"
  {"TYPE_FORWARD_ONLY"        1003
   "TYPE_SCROLL_INSENSITIVE"  1004
   "TYPE_SCROLL_SENSITIVE"    1005
   "CONCUR_READ_ONLY"         1007
   "CONCUR_UPDATABLE"         1008
   "HOLD_CURSORS_OVER_COMMIT" 1
   "CLOSE_CURSORS_AT_COMMIT"  2
   "FETCH_FORWARD"            1000
   "FETCH_REVERSE"            1001
   "FETCH_UNKNOWN"            1002})

(clojure.core/__register-class-statics! "java.sql.Connection"
  {"TRANSACTION_NONE"             0
   "TRANSACTION_READ_UNCOMMITTED" 1
   "TRANSACTION_READ_COMMITTED"   2
   "TRANSACTION_REPEATABLE_READ"  4
   "TRANSACTION_SERIALIZABLE"     8})

(clojure.core/__register-class-statics! "java.sql.Statement"
  {"RETURN_GENERATED_KEYS" 1
   "NO_GENERATED_KEYS"     2
   "CLOSE_CURRENT_RESULT"  1
   "KEEP_CURRENT_RESULT"   2
   "CLOSE_ALL_RESULTS"     3
   "SUCCESS_NO_INFO"       -2
   "EXECUTE_FAILED"        -3})

;; --- shim object plumbing ----------------------------------------------------
(defn- tt [tag] (jolt.host/tagged-table tag))
(defn- tget [t k] (jolt.host/ref-get t k))
(defn- tput! [t k v] (jolt.host/ref-put! t k v))
(defn- table? [x] (jolt.host/table? x))

(defn- tagged? [x tag] (and (table? x) (= tag (tget x :jolt/type))))

(defn- sql-error
  "Throw as java.sql.SQLException by class, so a caller's (catch SQLException ...)
  matches on the class rather than on anything we put in ex-data."
  [msg]
  (throw (jolt.host/throwable "java.sql.SQLException" (str msg))))

;; The drivers report failures as ex-info carrying :jdbc/sql-error. Re-throw those
;; as typed SQLExceptions at the shim boundary so clojure.jdbc and its callers see
;; the class they expect.
;;
;; A driver that knows the failure's SQLState and vendor error code puts them in
;; the same ex-data as :jdbc/sql-state (a string) and :jdbc/error-code (an int),
;; and getSQLState / getErrorCode answer them. Without them those answer nil and
;; 0, as before.
(defn- driver-exception
  "The class-name throwable (java.sql.SQLException or a subclass) for e: a
  driver's :jdbc/sql-error ex-info, or an SQLException the shim already raised,
  whose SQLState and code carry over."
  [class-name e]
  (let [d (ex-data e)
        msg (str (ex-message e))
        [state code] (if (instance? java.sql.SQLException e)
                       [(.getSQLState e) (let [c (.getErrorCode e)] (when-not (zero? c) c))]
                       [(:jdbc/sql-state d) (:jdbc/error-code d)])]
    (cond
      (and (nil? state) (nil? code)) (jolt.host/throwable class-name msg)
      (= class-name "java.sql.BatchUpdateException") (java.sql.BatchUpdateException. msg state (or code 0) (int-array 0))
      :else (java.sql.SQLException. msg state (or code 0)))))

(defn- as-sql-error [e]
  (if (:jdbc/sql-error (ex-data e))
    (throw (driver-exception "java.sql.SQLException" e))
    (throw e)))

(defmacro ^:private sql-try [& body]
  `(try ~@body (catch Exception e# (as-sql-error e#))))

;; --- driver-facing operations ------------------------------------------------
(defn- vendor [conn] (tget conn :vendor))
(defn- handle
  "The driver handle behind `conn`. A closed connection has none to give: its
  handle is freed, or back in a pool and lent to someone else."
  [conn]
  (when (tget conn :closed) (sql-error "connection is closed"))
  (tget conn :handle))

;; --- driver registry ---------------------------------------------------------
;; One atom, one source of truth: :order is the registration order (it breaks
;; ties between uri prefixes) and :drivers maps the vendor keyword to the driver
;; map. See register-driver! for the keys a driver map carries.
(def ^:private registry (atom {:order [] :drivers {}}))

(def ^:private required-driver-keys
  [:uri-prefixes :vendor-names :connect :close :query-raw :update :execute-any
   :execute-batch :max-params :product-name :isolation :returning?])

(defn register-driver!
  "Register the driver map `m` under `vendor-kw`. Registering a vendor again
  replaces its entry and keeps its place in the order. Every name in
  :class-names becomes findable by Class/forName. Returns nil.

  Required keys: :uri-prefixes :vendor-names :connect :close :query-raw :update
  :execute-any :execute-batch :max-params :product-name :isolation :returning?.
  Optional keys: :class-names :read-only? :set-read-only! :set-schema!
  :set-isolation! :get-isolation :reduce-rows, and for pooling :valid?
  :in-transaction? :max-pool-size."
  [vendor-kw m]
  (let [missing (vec (remove #(contains? m %) required-driver-keys))]
    (when (seq missing)
      (throw (ex-info (str "driver " vendor-kw " is missing required keys: "
                           (str/join " " missing))
                      {:vendor vendor-kw :missing missing})))
    (when-not (set? (:vendor-names m))
      (throw (ex-info (str "driver " vendor-kw " :vendor-names must be a set of strings")
                      {:vendor vendor-kw :vendor-names (:vendor-names m)}))))
  (swap! registry
         (fn [{:keys [order drivers]}]
           {:order   (if (contains? drivers vendor-kw) order (conj order vendor-kw))
            :drivers (assoc drivers vendor-kw m)}))
  (doseq [n (:class-names m)]
    (clojure.core/__register-class-statics! n {}))
  nil)

(defn driver-of
  "The driver map registered for the vendor behind `conn`."
  [conn]
  (get (:drivers @registry) (vendor conn)))

(defn returning?
  "True when the connection's driver answers generated keys through RETURNING."
  [conn]
  (boolean (:returning? (driver-of conn))))

(defn product-name
  "The driver's product name, as getDatabaseProductName reports it."
  [conn]
  (:product-name (driver-of conn)))

(defn- driver-for-uri
  "[vendor-kw driver-map] of the first driver, in registration order, with a
  prefix that `uri` starts with, or nil."
  [uri]
  (let [{:keys [order drivers]} @registry]
    (some (fn [kw]
            (let [m (get drivers kw)]
              (when (some #(str/starts-with? uri %) (:uri-prefixes m))
                [kw m])))
          order)))

(defn- driver-for-vendor
  "[vendor-kw driver-map] of the driver that answers to `v`, a lower-case name."
  [v]
  (let [{:keys [order drivers]} @registry]
    (some (fn [kw]
            (let [m (get drivers kw)]
              (when (contains? (:vendor-names m) v) [kw m])))
          order)))

(defn- run-query
  "Execute `sql` and return {:labels [...] :rows [[v ...]]}."
  [conn sql params]
  (sql-try
    ((:query-raw (driver-of conn)) (handle conn) sql params)))

(defn- run-update
  "Execute `sql` and return the number of rows it affected."
  [conn sql params]
  (sql-try
    ((:update (driver-of conn)) (handle conn) sql params)))

(defn execute-any
  "Execute `sql` ONCE and report both faces: {:labels [...] :rows [[...]]
  :count n}. A statement that returns a result set (SELECT, RETURNING) fills
  labels/rows; one that does not reports its update count. next.jdbc's
  execute!/execute-one!/plan sit on this, so they never run a statement twice
  to learn which kind it was."
  [conn sql params]
  (sql-try
    ((:execute-any (driver-of conn)) (handle conn) sql params)))

(defn reduce-rows
  "Reduce the rows of `sql` as the driver produces them. (make-rf labels)
  answers the reducing fn, called as (rf acc row-values); a reduced value
  stops the reduce early, and the result comes back unwrapped. `opts` carries
  :fetch-size, the rows a driver may fetch at a time. A driver without an
  optional :reduce-rows key is reduced over its execute-any result instead,
  which holds every row at once."
  [conn sql params opts make-rf init]
  (sql-try
    (if-let [rr (:reduce-rows (driver-of conn))]
      (rr (handle conn) sql params opts make-rf init)
      (let [{:keys [labels rows]} ((:execute-any (driver-of conn)) (handle conn) sql params)]
        (reduce (make-rf labels) init rows)))))

(defn execute-batch
  "Run `sql` once per parameter group: compiled once, and on postgres
  pipelined. Answers [{:labels :rows :count} ...], one per group. Outside a
  transaction the batch runs in one of its own. A failure is a
  BatchUpdateException, the class JDBC raises for a batch."
  [conn sql groups]
  (try
    ((:execute-batch (driver-of conn)) (handle conn) sql groups)
    (catch Exception e
      (if (:jdbc/sql-error (ex-data e))
        (throw (driver-exception "java.sql.BatchUpdateException" e))
        (throw e)))))

(defn max-params
  "The most ? parameters one statement may carry on this connection."
  [conn]
  ((:max-params (driver-of conn)) (handle conn)))

;; --- java.sql.ResultSetMetaData ----------------------------------------------
(defn- make-rsmeta [labels]
  (let [t (tt :jdbc/rsmeta)] (tput! t :labels labels) t))

(clojure.core/__register-class-methods! :jdbc/rsmeta
  {"getColumnCount" (fn [self] (count (tget self :labels)))
   ;; JDBC indexes columns from 1
   "getColumnLabel" (fn [self i] (nth (tget self :labels) (dec i)))
   "getColumnName"  (fn [self i] (nth (tget self :labels) (dec i)))})

;; --- java.sql.ResultSet ------------------------------------------------------
;; The drivers hand back every row at once, so this is a cursor over a vector
;; rather than a live server-side cursor. .next walks it; a fetch that streamed on
;; the JVM is eager here, which is a real difference and not just an internal one.
(defn- make-resultset [{:keys [labels rows]}]
  (let [t (tt :jdbc/resultset)]
    (tput! t :labels (or labels []))
    (tput! t :rows (or rows []))
    (tput! t :pos -1)
    (tput! t :closed false)
    t))

(defn- rs-current [self]
  (let [pos (tget self :pos) rows (tget self :rows)]
    (when (and (>= pos 0) (< pos (count rows))) (nth rows pos))))

(clojure.core/__register-class-methods! :jdbc/resultset
  {"next" (fn [self]
            (let [pos (inc (tget self :pos))]
              (tput! self :pos pos)
              (< pos (count (tget self :rows)))))
   "getMetaData" (fn [self] (make-rsmeta (tget self :labels)))
   "getObject" (fn [self i]
                 (let [row (or (rs-current self) (sql-error "ResultSet not positioned on a row"))]
                   (if (number? i)
                     (nth row (dec i))
                     ;; by label, case-insensitively, as JDBC does
                     (let [labels (tget self :labels)
                           idx (first (keep-indexed
                                       (fn [n l] (when (= (str/lower-case l)
                                                          (str/lower-case (str i))) n))
                                       labels))]
                       (if idx (nth row idx) (sql-error (str "no such column: " i)))))))
   "close" (fn [self] (tput! self :closed true) nil)
   "isClosed" (fn [self] (tget self :closed))})

;; --- java.sql.PreparedStatement ----------------------------------------------
;; Params arrive one at a time through .setObject at 1-based indexes, so collect
;; them in a map and flatten to a vector at execute time. That way a caller who
;; sets them out of order still gets them in order.
(defn- make-prepared [conn sql opts]
  (let [t (tt :jdbc/prepared)]
    (tput! t :conn conn)
    (tput! t :sql sql)
    (tput! t :params {})
    (tput! t :returning (:returning opts))
    (tput! t :max-rows (:max-rows opts))
    (tput! t :batch [])
    (tput! t :keys nil)
    (tput! t :closed false)
    t))

(defn- param-vec [self]
  (let [m (tget self :params)]
    (if (empty? m)
      []
      (mapv (fn [i] (get m i)) (range 1 (inc (apply max (keys m))))))))

(defn- limit-rows [self {:keys [labels rows]}]
  (let [n (tget self :max-rows)]
    {:labels labels :rows (if (and n (pos? n)) (vec (take n rows)) rows)}))

(defn- skip-quoted
  "The index after the quoted run in sql that opens at i with quote character q.
  A doubled quote continues the run and a backslash is an ordinary character,
  the way PostgreSQL (standard_conforming_strings) and SQLite read it. The
  exception is a PostgreSQL escape string, a ' right after an E or e that is not
  the tail of a longer word, where a backslash escapes the next character."
  [sql i q]
  (let [n (count sql)
        word-char? (fn [c] (or (Character/isLetterOrDigit c) (= c \_) (= c \$)))
        escape? (and (= q \') (pos? i) (contains? #{\E \e} (nth sql (dec i)))
                     (or (< i 2) (not (word-char? (nth sql (- i 2))))))]
    (loop [j (inc i)]
      (cond (>= j n) n
            (and escape? (= \\ (nth sql j))) (recur (+ j 2))
            (= q (nth sql j)) (if (and (< (inc j) n) (= q (nth sql (inc j))))
                                (recur (+ j 2))
                                (inc j))
            :else (recur (inc j))))))

(defn- skip-comment
  "The index after the -- or /* */ comment that opens at i in sql, or nil when
  none opens there."
  [sql i]
  (let [n (count sql)
        c (nth sql i)
        nxt (when (< (inc i) n) (nth sql (inc i)))]
    (cond
      (and (= c \-) (= nxt \-)) (let [j (str/index-of sql "\n" i)] (if j (inc j) n))
      (and (= c \/) (= nxt \*)) (let [j (str/index-of sql "*/" (+ i 2))] (if j (+ j 2) n))
      :else nil)))

(defn- skip-opaque
  "The index after the comment or postgres dollar-quoted body that opens at i in
  sql, or nil when neither does. A $1 parameter is not a dollar quote."
  [sql i]
  (or (skip-comment sql i)
      (when (and (= \$ (nth sql i)) (pg/token-start? sql i))
        (when-let [taglen (pg/dollar-tag-len sql (count sql) i)]
          (pg/skip-dollar-quoted sql (count sql) i taglen)))))

(defn- first-statement-word
  "The first of SELECT, INSERT, UPDATE, DELETE or REPLACE (upper-cased) found
  at parenthesis depth 0 in sql, skipping quoted strings, quoted identifiers,
  dollar-quoted bodies and comments. Answers nil when there is none."
  [sql]
  (let [n (count sql)
        kw #{"SELECT" "INSERT" "UPDATE" "DELETE" "REPLACE"}
        word-char? (fn [c] (or (Character/isLetterOrDigit c) (= c \_) (= c \$)))]
    (loop [i 0 depth 0]
      (when (< i n)
        (let [c (nth sql i)
              skipped (skip-opaque sql i)]
          (cond
            skipped (recur skipped depth)
            (contains? #{\' \" \`} c) (recur (skip-quoted sql i c) depth)
            (= c \() (recur (inc i) (inc depth))
            (= c \)) (recur (inc i) (dec depth))
            (word-char? c)
            (let [j (loop [j i] (if (and (< j n) (word-char? (nth sql j))) (recur (inc j)) j))
                  w (str/upper-case (subs sql i j))]
              (if (and (zero? depth) (contains? kw w))
                w
                (recur j depth)))
            :else (recur (inc i) depth)))))))

(defn- first-semicolon
  "The index of the first ; in sql outside quoted strings, quoted identifiers,
  dollar-quoted bodies and comments, or nil."
  [sql]
  (let [n (count sql)]
    (loop [i 0]
      (when (< i n)
        (let [c (nth sql i)
              skipped (skip-opaque sql i)]
          (cond
            skipped (recur skipped)
            (contains? #{\' \" \`} c) (recur (skip-quoted sql i c))
            (= c \;) i
            :else (recur (inc i))))))))

(defn- only-blank-after?
  "True when sql from index i holds nothing but whitespace and comments."
  [sql i]
  (let [n (count sql)]
    (loop [i i]
      (if (>= i n)
        true
        (if-let [j (skip-comment sql i)]
          (recur j)
          (if (Character/isWhitespace (nth sql i)) (recur (inc i)) false))))))

(defn- dml-statement?
  "True when sql, after leading whitespace and -- or /* */ comments, starts with
  INSERT, UPDATE or DELETE, or starts with WITH and the statement after its
  CTEs (the first SELECT, INSERT, UPDATE, DELETE or REPLACE at depth 0) is an
  INSERT, UPDATE or DELETE."
  [sql]
  (let [body (str/replace-first sql #"(?s)^(?:\s+|--[^\n]*(?:\n|$)|/\*.*?\*/)*" "")]
    (boolean
     (or (re-find #"(?i)^(INSERT|UPDATE|DELETE)\b" body)
         (and (re-find #"(?i)^WITH\b" body)
              (contains? #{"INSERT" "UPDATE" "DELETE"} (first-statement-word body)))))))

;; RETURNING is how the generated keys come back on a driver that has the clause,
;; since neither has a JDBC-style generated-keys channel. :all / true asks for the
;; whole row, which is what postgres' own driver gives for RETURN_GENERATED_KEYS;
;; a sequence of names asks for those columns. Only INSERT, UPDATE and DELETE take
;; a RETURNING, and a statement that already has one is left alone.
(defn with-returning
  "sql with a RETURNING clause appended, or nil when none applies. `r` is true or
  :all for RETURNING *, or a seq of names for RETURNING a, b. The first ; outside
  quotes and comments is cut along with any whitespace and comments after it, and
  a statement with anything else after that ; answers nil. Leading comments are
  skipped, and a WITH statement counts when its main statement is an INSERT,
  UPDATE or DELETE. RETURNING goes on a new line so a trailing -- comment cannot
  swallow it. Anything that is not an INSERT, UPDATE or DELETE, or that already
  says RETURNING, answers nil, as does any other `r`."
  [sql r]
  (when (and (dml-statement? sql)
             (not (re-find #"(?i)\bRETURNING\b" sql)))
    (let [semi (first-semicolon sql)]
      (when (or (nil? semi) (only-blank-after? sql (inc semi)))
        (let [base (str/trimr (if semi (subs sql 0 semi) sql))]
          (cond
            (or (true? r) (= :all r)) (str base "\nRETURNING *")
            (sequential? r)           (str base "\nRETURNING " (str/join ", " (map name r)))
            :else                     nil))))))

(defn- returning-sql [self]
  (with-returning (tget self :sql) (tget self :returning)))

;; A driver without RETURNING reports the last generated id, the way Connector/J
;; does: one GENERATED_KEY column, and no row when there was no id.
(defn- insert-id-keys [id]
  {:labels ["GENERATED_KEY"] :rows (if (and id (pos? id)) [[id]] [])})

(clojure.core/__register-class-methods! :jdbc/prepared
  {"setObject" (fn [self i v] (tput! self :params (assoc (tget self :params) i v)) nil)
   "setString" (fn [self i v] (tput! self :params (assoc (tget self :params) i v)) nil)
   "setNull"   (fn [self i & _] (tput! self :params (assoc (tget self :params) i nil)) nil)

   "executeQuery" (fn [self]
                    (make-resultset
                     (limit-rows self (run-query (tget self :conn) (tget self :sql)
                                                 (param-vec self)))))

   "executeUpdate" (fn [self]
                     (let [conn (tget self :conn)
                           params (param-vec self)]
                       (cond
                         (and (tget self :returning) (not (returning? conn)))
                         ;; no RETURNING on this driver: run it once and keep the
                         ;; insert id for getGeneratedKeys
                         (let [res (execute-any conn (tget self :sql) params)]
                           (tput! self :keys (insert-id-keys (:insert-id res)))
                           (:count res))

                         (returning-sql self)
                         ;; run it as a query so the RETURNING rows can be handed
                         ;; back from getGeneratedKeys, and report the row count
                         (let [res (run-query conn (returning-sql self) params)]
                           (tput! self :keys res)
                           (count (:rows res)))

                         :else
                         (do (tput! self :keys nil)
                             (run-update conn (tget self :sql) params)))))

   ;; An empty ResultSet when nothing was requested is what makes insert! fall back
   ;; to the update count, which is how it behaves on a driver without generated
   ;; keys.
   "getGeneratedKeys" (fn [self]
                        (make-resultset (or (tget self :keys) {:labels [] :rows []})))

   "addBatch" (fn [self & _]
                (tput! self :batch (conj (tget self :batch) (param-vec self)))
                (tput! self :params {})
                nil)
   ;; One prepared statement for the whole batch. When keys were asked for,
   ;; the RETURNING rows of every group come back from getGeneratedKeys, as
   ;; they do from a JVM driver after a batch.
   "executeBatch" (fn [self]
                    (let [conn (tget self :conn)
                          plain? (and (tget self :returning) (not (returning? conn)))
                          rsql (when-not plain? (returning-sql self))
                          res (execute-batch conn (or rsql (tget self :sql))
                                             (tget self :batch))]
                      (tput! self :batch [])
                      (tput! self :keys
                             (cond
                               plain? {:labels ["GENERATED_KEY"]
                                       :rows (into [] (comp (keep :insert-id) (filter pos?)
                                                            (map vector))
                                                   res)}
                               rsql   {:labels (or (:labels (first res)) [])
                                       :rows (into [] (mapcat :rows) res)}))
                      (mapv :count res)))

   "setQueryTimeout" (fn [self _] nil)
   "setFetchSize"    (fn [self _] nil)
   "setMaxRows"      (fn [self n] (tput! self :max-rows n) nil)
   ;; java.sql.Statement declares getConnection, and a PreparedStatement is one:
   ;; clojure.jdbc's lazy cursor reads the connection back off the statement to
   ;; decide whether it is inside a transaction.
   "getConnection"   (fn [self] (tget self :conn))
   "close"           (fn [self] (tput! self :closed true) nil)
   "isClosed"        (fn [self] (tget self :closed))})

;; --- java.sql.Statement ------------------------------------------------------
;; createStatement backs the no-parameter execute path, which batches a single SQL
;; string, and next.jdbc's connection wrapper, which forwards to it so migratus can
;; read a table's columns through executeQuery.
(defn- make-statement [conn]
  (let [t (tt :jdbc/statement)]
    (tput! t :conn conn) (tput! t :batch []) (tput! t :closed false) t))

(clojure.core/__register-class-methods! :jdbc/statement
  {"addBatch" (fn [self sql] (tput! self :batch (conj (tget self :batch) sql)) nil)
   ;; A batch entry that fails raises BatchUpdateException, not a bare
   ;; SQLException — that is the class the JVM throws and the one a caller
   ;; catches to tell "one statement in the batch failed" from any other SQL
   ;; error. The counts collected before the failure travel with it, as they do
   ;; on the JVM.
   "executeBatch" (fn [self]
                    (let [conn (tget self :conn)]
                      (loop [sqls (seq (tget self :batch)) counts []]
                        (if-not sqls
                          counts
                          (let [c (try (run-update conn (first sqls) [])
                                       (catch Exception e
                                         (throw (driver-exception
                                                 "java.sql.BatchUpdateException" e))))]
                            (recur (next sqls) (conj counts c)))))))
   "executeUpdate" (fn [self sql] (run-update (tget self :conn) sql []))
   "executeQuery" (fn [self sql] (make-resultset (run-query (tget self :conn) sql [])))
   "setQueryTimeout" (fn [self _] nil)
   "getConnection" (fn [self] (tget self :conn))
   "close" (fn [self] (tput! self :closed true) nil)})

;; --- java.sql.DatabaseMetaData -----------------------------------------------
(defn- make-dbmeta [conn]
  (let [t (tt :jdbc/dbmeta)] (tput! t :conn conn) t))

(clojure.core/__register-class-methods! :jdbc/dbmeta
  {"getDatabaseProductName" (fn [self] (product-name (tget self :conn)))
   "getConnection" (fn [self] (tget self :conn))})

;; --- java.sql.Connection -----------------------------------------------------
;; Transactions go through the same BEGIN / SAVEPOINT sequence the drivers already
;; understand. Autocommit off means a transaction is open, so BEGIN is issued on
;; the transition rather than eagerly.
(defn- make-connection [vendor m handle]
  (let [t (tt :jdbc/connection)]
    (tput! t :vendor vendor)
    (tput! t :handle handle)
    (tput! t :close-fn (fn [] ((:close m) handle)))
    (tput! t :autocommit true)
    (tput! t :readonly (boolean (when-let [f (:read-only? m)] (f handle))))
    ;; The isolation a connection reports before anyone sets one is the driver's,
    ;; not a constant: sqlite serializes by nature and its JDBC driver answers
    ;; SERIALIZABLE, while postgres starts at READ_COMMITTED like other MVCC
    ;; engines. Reporting 2 for both told a caller sqlite was weaker than it is.
    ;; A driver with a :get-isolation hook is asked instead, so this is only its
    ;; fallback.
    (tput! t :isolation (:isolation m))
    (tput! t :savepoints [])
    (tput! t :closed false)
    t))

(defn- exec! [conn sql] (run-update conn sql []))

(def ^:private iso-levels
  {1 "READ UNCOMMITTED" 2 "READ COMMITTED" 4 "REPEATABLE READ" 8 "SERIALIZABLE"})

(defn- set-isolation!
  "Refuse a level outside the four JDBC ones, then hand it to the driver's
  :set-isolation! hook, if it has one, with whether a transaction is open. A
  driver without the hook only records the level."
  [conn level]
  (when-not (iso-levels level)
    (sql-error (str "Unsupported transaction isolation level: " level)))
  (when-let [f (:set-isolation! (driver-of conn))]
    (sql-try (f (handle conn) level (not (tget conn :autocommit))))))

(defn- get-isolation
  "The driver's :get-isolation hook when it has one, so a server-configured
  default reads back correctly; otherwise the last level set."
  [conn]
  (if-let [f (:get-isolation (driver-of conn))]
    (sql-try (f (handle conn)))
    (tget conn :isolation)))

(clojure.core/__register-class-methods! :jdbc/connection
  {"createStatement"  (fn [self & _] (make-statement self))
   ;; the overloads differ only in how generated keys are asked for: an int is
   ;; RETURN_GENERATED_KEYS, an array of names asks for those columns
   "prepareStatement" (fn [self sql & args]
                        (let [a (first args)]
                          (make-prepared self sql
                                         (cond
                                           (nil? a) {}
                                           (number? a) (if (= 1 a) {:returning :all} {})
                                           ;; clojure.jdbc passes the column
                                           ;; names as a String[], which is not
                                           ;; sequential?
                                           (or (sequential? a) (.isArray (class a)))
                                           {:returning (vec a)}
                                           :else {}))))

   "setAutoCommit" (fn [self v]
                     (let [v (boolean v)]
                       (when (not= v (tget self :autocommit))
                         (if v
                           (when-not (tget self :closed) (exec! self "COMMIT"))
                           (exec! self "BEGIN"))
                         (tput! self :autocommit v))
                       nil))
   "getAutoCommit" (fn [self] (tget self :autocommit))

   "commit" (fn [self]
              (exec! self "COMMIT")
              (when-not (tget self :autocommit) (exec! self "BEGIN"))
              nil)
   "rollback" (fn [self & [sp]]
                (if sp
                  (exec! self (str "ROLLBACK TO SAVEPOINT " (tget sp :name)))
                  (do (exec! self "ROLLBACK")
                      (when-not (tget self :autocommit) (exec! self "BEGIN"))))
                nil)

   "setSavepoint" (fn [self & [nm]]
                    (let [n (count (tget self :savepoints))
                          name (or nm (str "jdbc_sp_" n))
                          sp (tt :jdbc/savepoint)]
                      (tput! sp :name name)
                      (tput! self :savepoints (conj (tget self :savepoints) name))
                      (exec! self (str "SAVEPOINT " name))
                      sp))
   "releaseSavepoint" (fn [self sp]
                        (exec! self (str "RELEASE SAVEPOINT " (tget sp :name)))
                        nil)

   ;; the driver may refuse (a read-only server session it cannot leave); the
   ;; flag only changes once the hook has accepted
   "setReadOnly" (fn [self v]
                   (when-let [f (:set-read-only! (driver-of self))]
                     (sql-try (f (handle self) (boolean v))))
                   (tput! self :readonly (boolean v))
                   nil)
   "isReadOnly"  (fn [self] (tget self :readonly))
   "setTransactionIsolation" (fn [self v] (set-isolation! self v) (tput! self :isolation v) nil)
   "getTransactionIsolation" (fn [self] (get-isolation self))
   "setSchema" (fn [self s]
                 (when-let [f (and s (:set-schema! (driver-of self)))]
                   (sql-try (f (handle self) s)))
                 (tput! self :schema s)
                 nil)

   "getMetaData" (fn [self] (make-dbmeta self))
   "isClosed" (fn [self] (tget self :closed))
   "close" (fn [self]
             (when-not (tget self :closed)
               ((tget self :close-fn))
               (tput! self :closed true))
             nil)})

(clojure.core/__register-class-methods! :jdbc/savepoint
  {"getSavepointName" (fn [self] (tget self :name))})

;; --- instance? / catch -------------------------------------------------------
;; clojure.jdbc dispatches protocols on these classes and uses with-open, so the
;; shim values have to answer instance? for them.
(def ^:private class-tags
  {"java.sql.Connection"       :jdbc/connection
   "java.sql.PreparedStatement" :jdbc/prepared
   "java.sql.Statement"        :jdbc/statement
   "java.sql.ResultSet"        :jdbc/resultset
   "java.sql.ResultSetMetaData" :jdbc/rsmeta
   "java.sql.DatabaseMetaData" :jdbc/dbmeta
   "java.sql.Savepoint"        :jdbc/savepoint})

;; Answer true or nil, never false. nil means "not one of mine, keep looking",
;; while false settles the question for every other library's check as well: the
;; first non-nil answer wins. next.jdbc registers its own check so its connection
;; wrapper answers instance? java.sql.Connection, which is how migratus picks its
;; Connection branch, and returning false here silently overruled it.
(clojure.core/__register-instance-check!
  (fn [cn val]
    (when-let [tag (get class-tags cn)]
      ;; a PreparedStatement is a Statement too
      (when (or (tagged? val tag)
                (and (= cn "java.sql.Statement") (tagged? val :jdbc/prepared)))
        true))))

;; Report the java.sql class name for (class x) and, more importantly, so a
;; protocol extended to java.sql.Connection dispatches on these values.
;; clojure.jdbc extends IConnection to java.sql.Connection returning `this`, and
;; without this that arm never fires.
(def ^:private tag->class
  (into {} (map (fn [[c t]] [t c]) class-tags)))

(defn- simple-name [c] (let [i (str/last-index-of c ".")] (if i (subs c (inc i)) c)))

;; Graft these onto the class hierarchy so the NAMES are ones jolt models. That
;; is what makes an extension written against the imported simple name — the way
;; clojure.jdbc writes them — file under "PreparedStatement" rather than under
;; the extending namespace, where no value could carry it.
(jolt.host/register-class-supers! "java.sql.PreparedStatement" ["java.sql.Statement"])
(jolt.host/register-class-supers! "java.sql.Statement" [])
(jolt.host/register-class-supers! "java.sql.Connection" [])
(jolt.host/register-class-supers! "java.sql.ResultSet" [])
(jolt.host/register-class-supers! "java.sql.ResultSetMetaData" [])
(jolt.host/register-class-supers! "java.sql.DatabaseMetaData" [])
(jolt.host/register-class-supers! "java.sql.Savepoint" [])

;; Every name one of these values answers to: its own class, its supertypes, and
;; the SIMPLE spelling of each.
;;
;; The simple spellings are not decoration. A library that imports the class and
;; extends a protocol to the bare name —
;;
;;     (:import java.sql.PreparedStatement)
;;     (extend-protocol proto/IFetch PreparedStatement (fetch [stmt conn opts] …))
;;
;; which is exactly how clojure.jdbc's jdbc.impl is written — files that impl
;; under the tag "PreparedStatement". A value answering only to
;; "java.sql.PreparedStatement" never reaches it, and the extension silently does
;; not fire: (jdbc/fetch conn stmt) died with "No method fetch in
;; jdbc.proto/IFetch" while the fully-qualified arms next to it worked.
(defn- shim-tags [c]
  (into [] (mapcat (fn [n] [n (simple-name n)]))
        (if (= c "java.sql.PreparedStatement")
          ["java.sql.PreparedStatement" "java.sql.Statement"]
          [c])))

(clojure.core/__register-class!
  (fn [x] (and (table? x) (contains? tag->class (tget x :jolt/type))))
  (fn [x] (get tag->class (tget x :jolt/type)))
  (fn [x] (shim-tags (get tag->class (tget x :jolt/type)))))

;; --- connection construction -------------------------------------------------
(defn- pct-encode
  "Percent-encode s as UTF-8 for a uri's userinfo: RFC 3986 unreserved
  characters pass, every other byte becomes %XX. (URLEncoder would turn a space
  into +, which a uri's userinfo does not read as a space.)"
  [s]
  (apply str
         (map (fn [b]
                (let [b (bit-and b 0xFF)
                      c (char b)]
                  (if (or (<= 65 b 90) (<= 97 b 122) (<= 48 b 57) (#{\- \. \_ \~} c))
                    c
                    (format "%%%02X" b))))
              (.getBytes (str s) "UTF-8"))))

(defn- pct-decode
  "Percent-decode s as UTF-8. `+` stays a plus, and a malformed escape is kept
  as written."
  [s]
  (if-not (str/includes? s "%")
    s
    (let [bs (.getBytes ^String s "UTF-8")
          n (alength bs)
          out (java.io.ByteArrayOutputStream.)
          hex (fn [b] (let [d (Character/digit (char (bit-and b 0xFF)) 16)] (when (<= 0 d) d)))]
      (loop [i 0]
        (when (< i n)
          (let [b (aget bs i)
                h (when (and (= b 37) (< (+ i 2) n)) (hex (aget bs (+ i 1))))
                l (when h (hex (aget bs (+ i 2))))]
            (if (and h l)
              (do (.write out (int (+ (* 16 h) l))) (recur (+ i 3)))
              (do (.write out (int (bit-and b 0xFF))) (recur (inc i)))))))
      (String. (.toByteArray out) "UTF-8"))))

(defn- pg-uri [{:keys [subname host port user password dbname] :as spec}]
  (let [;; subname is JDBC's //host:port/db
        sn (or subname "")
        sn (if (str/starts-with? sn "//") (subs sn 2) sn)
        [hostport db] (let [i (str/index-of sn "/")]
                        (if i [(subs sn 0 i) (subs sn (inc i))] ["" sn]))
        [db qs] (let [i (str/index-of (or db "") "?")]
                  (if i [(subs db 0 i) (subs db (inc i))] [db nil]))
        params (when qs
                 (into {} (map (fn [kv]
                                 (let [[k v] (str/split kv #"=" 2)] [k v]))
                               (str/split qs #"&"))))
        ;; map :user and :password are raw, but a query value is uri-encoded
        user (or user (some-> (get params "user") pct-decode))
        password (or password (some-> (get params "password") pct-decode))]
    (str "postgres://"
         (when user (str (pct-encode user) (when password (str ":" (pct-encode password))) "@"))
         (if (str/blank? hostport) (str (or host "127.0.0.1")
                                        (when port (str ":" port)))
             hostport)
         "/" (or (when-not (str/blank? db) db) dbname (:name spec)))))

;; clojure.jdbc's uri->dbspec leaves "//" in front of the subname
;; ("jdbc:sqlite://:memory:"), and its :vendor/:name form builds
;; "//<host>[:port]/<name>" with host defaulting to 127.0.0.1. A host means
;; nothing to sqlite, so the local spellings of one are dropped; anything else
;; is left as the path it already was.
(defn- sqlite-name [n]
  (let [n (str n)]
    (if-let [[_ nm] (re-matches #"//(?:127\.0\.0\.1|localhost)(?::\d+)?/(.*)" n)]
      nm
      (if (str/starts-with? n "//") (subs n 2) n))))

(defn- sqlite-path
  "The file sqlite opens for a uri string (the \"sqlite:\" prefix comes off) or
  a dbspec map."
  [spec]
  (if (string? spec)
    (if (str/starts-with? spec "sqlite:") (subs spec 7) spec)
    (sqlite-name (or (:subname spec) (:name spec)))))

;; --- the built-in drivers ----------------------------------------------------
(register-driver!
 :sqlite
 {:uri-prefixes  ["sqlite:"]
  :vendor-names  #{"sqlite" "sqlite3"}
  :class-names   ["org.sqlite.JDBC"]
  :product-name  "SQLite"
  ;; sqlite serializes by nature and its JDBC driver answers SERIALIZABLE
  :isolation     8
  :returning?    true
  ;; a uri string (the "sqlite:" prefix comes off) or a dbspec map
  :connect       (fn [spec]
                   (let [h (sqlite/open (sqlite-path spec))]
                     (sqlite/query-raw h "PRAGMA foreign_keys=1;" [])
                     h))
  ;; every connection to :memory: is a database of its own, so a pool of them
  ;; would scatter one program's tables across several
  :max-pool-size (fn [spec]
                   (let [p (sqlite-path spec)]
                     (when (or (= "" p) (str/includes? p ":memory:") (str/includes? p "mode=memory"))
                       1)))
  :in-transaction? (fn [h] (sqlite/in-transaction? h))
  :close         (fn [h] (sqlite/close h))
  :query-raw     (fn [h sql params] (sqlite/query-raw h sql params))
  :update        (fn [h sql params]
                   (sqlite/query-raw h sql params)
                   (sqlite/changes h))
  :execute-any   (fn [h sql params]
                   (let [before (sqlite/total-changes h)
                         {:keys [labels rows]} (sqlite/query-raw h sql params)]
                     {:labels labels :rows rows
                      ;; a total-changes delta, not changes(): changes() reads
                      ;; stale after DDL (it reports the last DML statement)
                      :count (if (seq labels) 0 (- (sqlite/total-changes h) before))}))
  :reduce-rows   (fn [h sql params _opts make-rf init]
                   (sqlite/reduce-raw h sql params make-rf init))
  :execute-batch (fn [h sql groups] (sqlite/execute-batch h sql groups))
  :max-params    (fn [h] (sqlite/max-params h))
  ;; sqlite has only SERIALIZABLE and READ UNCOMMITTED, so like its JDBC driver
  ;; it runs READ COMMITTED and REPEATABLE READ as SERIALIZABLE, which JDBC
  ;; allows, and reports back the level it was given
  :set-isolation! (fn [h level _]
                    (sqlite/query-raw h (if (= 1 level)
                                          "PRAGMA read_uncommitted = true"
                                          "PRAGMA read_uncommitted = false")
                                      [])
                    nil)})

(register-driver!
 :postgresql
 {:uri-prefixes  ["postgres"]
  :vendor-names  #{"postgresql" "postgres" "pgsql"}
  :class-names   ["org.postgresql.Driver"]
  :product-name  "PostgreSQL"
  ;; postgres starts at READ_COMMITTED like other MVCC engines
  :isolation     2
  :returning?    true
  ;; a uri string goes straight to libpq, a dbspec map is turned into one
  :connect       (fn [spec] (pg/connect (if (string? spec) spec (pg-uri spec))))
  :close         (fn [h] (pg/close h))
  :valid?        (fn [h] (pg/alive? h))
  :in-transaction? (fn [h] (pg/in-transaction? h))
  :query-raw     (fn [h sql params] (pg/all-raw h sql params))
  :update        (fn [h sql params] (pg/exec h sql params))
  :execute-any   (fn [h sql params] (pg/execute-any h sql params))
  :reduce-rows   (fn [h sql params opts make-rf init]
                   (pg/reduce-raw h sql params opts make-rf init))
  :execute-batch (fn [h sql groups] (pg/execute-batch h sql groups))
  :max-params    (fn [h] (pg/max-params h))
  :set-schema!   (fn [h s] (pg/exec h (str "SET search_path TO " s) []) nil)
  ;; SET TRANSACTION covers a transaction the shim already opened (and fails,
  ;; as pgjdbc does, once it has run a query), and the session form carries the
  ;; level to later transactions
  :set-isolation! (fn [h level in-tx?]
                    (let [l (iso-levels level)]
                      (when in-tx?
                        (pg/exec h (str "SET TRANSACTION ISOLATION LEVEL " l) []))
                      (pg/exec h (str "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL " l) [])
                      nil))
  ;; asked, as pgjdbc does, so a server-configured default reads back correctly
  :get-isolation (fn [h]
                   (let [l (-> (pg/all-raw h "SHOW transaction_isolation" []) :rows ffirst
                               str/upper-case)]
                     (some (fn [[n s]] (when (= s l) n)) iso-levels)))})

(defn- resolve-driver
  "[vendor-kw driver-map spec] for a uri string or dbspec map: the driver that
  serves it and the spec to hand its :connect (a uri loses its jdbc: prefix).
  Throws SQLException when no driver can serve it."
  [spec]
  (cond
    (string? spec)
    (let [s (if (str/starts-with? spec "jdbc:") (subs spec 5) spec)]
      (if-let [[kw m] (driver-for-uri s)]
        [kw m s]
        ;; no driver claims the string, so it is a sqlite path as it always was,
        ;; and the whole string is the path. A <scheme>:// string for any other
        ;; scheme is a uri for a driver that was never required, and it may hold
        ;; a password, so only the scheme is named.
        (let [scheme (second (re-find #"^([A-Za-z][A-Za-z0-9+.-]*)://" s))]
          (when (and scheme (not (#{"sqlite" "file"} (str/lower-case scheme))))
            (sql-error (str "no driver registered for " scheme
                            ":; require its driver namespace")))
          (if-let [m (get (:drivers @registry) :sqlite)]
            [:sqlite m spec]
            (sql-error "no driver claims this connection string and sqlite is not registered")))))

    (map? spec)
    (let [v (or (:subprotocol spec) (:vendor spec) (:dbtype spec))
          v (str/lower-case (str v))]
      (if-let [[kw m] (driver-for-vendor v)]
        [kw m spec]
        (sql-error (str "unsupported vendor for this driver: " v))))

    :else (sql-error (str "invalid dbspec: " (pr-str spec)))))

(defn connection
  "Open a java.sql.Connection shim for a clojure.jdbc dbspec. Recognises the
  classic :subprotocol/:subname form, the pretty :vendor/:name form, and a uri
  string; anything else is not a spec this library can serve."
  [spec]
  (if (tagged? spec :jdbc/connection)
    spec
    (let [[kw m s] (resolve-driver spec)]
      (make-connection kw m (sql-try ((:connect m) s))))))

;; --- pooling -----------------------------------------------------------------
;; db.datasource pools physical connections and lends each borrower a lease: a
;; connection of its own over the same driver handle, whose close gives the
;; handle back instead of closing it. The session state a borrower can change
;; (read-only, isolation, schema) lives on the lease, so the pool can compare it
;; with the state the physical connection was set up in.

(defn max-pool-size
  "The most connections a pool for `spec` should hold, when its driver limits
  it (one for an in-memory sqlite database, which each connection would
  otherwise get a separate copy of), or nil."
  [spec]
  (let [[_ m s] (resolve-driver spec)]
    (when-let [f (:max-pool-size m)] (f s))))

(defn session-state
  "The session settings a borrower can change on `conn`."
  [conn]
  {:readonly (tget conn :readonly) :isolation (tget conn :isolation) :schema (tget conn :schema)})

(defn set-session-state!
  "Record `state` (from session-state) as `conn`'s, without telling the driver:
  for a physical connection taking on the settings its setup lease made."
  [conn state]
  (doseq [[k v] state] (tput! conn k v))
  nil)

(defn lease
  "A connection over `phys`'s driver handle, in `phys`'s session state, whose
  close calls (on-close lease) rather than closing the handle."
  [phys on-close]
  (let [t (tt :jdbc/connection)]
    (doseq [k [:vendor :handle :readonly :isolation :schema]] (tput! t k (tget phys k)))
    (tput! t :autocommit true)
    (tput! t :savepoints [])
    (tput! t :closed false)
    (tput! t :close-fn (fn [] (on-close t)))
    t))

(defn in-transaction?
  "Whether `conn` is in a transaction: one it opened with autocommit off, or,
  when the driver can tell, one a raw BEGIN opened."
  [conn]
  (or (not (tget conn :autocommit))
      (boolean (when-let [f (:in-transaction? (driver-of conn))]
                 (sql-try (f (handle conn)))))))

(defn rollback!
  "Roll back whatever transaction `conn` is in and leave it in autocommit."
  [conn]
  (exec! conn "ROLLBACK")
  (tput! conn :autocommit true)
  (tput! conn :savepoints [])
  nil)

(defn valid?
  "Whether the driver still considers `conn`'s handle usable. Drivers without
  a :valid? hook are trusted."
  [conn]
  (if-let [f (:valid? (driver-of conn))]
    (boolean (f (handle conn)))
    true))

;; --- java.sql.DriverManager --------------------------------------------------
;; clojure.jdbc's dbspec->connection ends at (DriverManager/getConnection url
;; props) — the same place a JVM driver is reached through, once it has
;; registered itself. Serving that here is what lets a program which only
;; requires jdbc.core work.
;;
;; Extending proto/IConnection instead cannot do it: that extension has to load
;; AFTER clojure.jdbc's own to win, and this namespace has to load BEFORE them,
;; since they resolve the java.sql constants above as they compile. db.jdbc still
;; extends IConnection for the direct (jdbc/connection spec) path; this covers the
;; case where nothing of ours was required first.
(defn- driver-manager-connection
  ;; The properties argument carries the dbspec's leftover options. The native
  ;; drivers take their settings from the uri, so it is accepted and ignored
  ;; rather than refused — a caller that passes options gets a working connection
  ;; instead of an error about an argument this driver has no use for.
  ([url] (driver-manager-connection url nil))
  ([url _props]
   (let [u (str url)
         u (if (str/starts-with? u "jdbc:") (subs u 5) u)
         i (str/index-of u ":")]
     ;; Hand the vendor and the rest to the dbspec branch above rather than
     ;; parsing the uri again here: clojure.jdbc reaches this with the subname
     ;; still carrying the "//" its uri->dbspec put there ("jdbc:sqlite://:memory:"),
     ;; and that branch is what already knows to strip it.
     (if i
       (connection {:subprotocol (subs u 0 i) :subname (subs u (inc i))})
       (connection u)))))

(let [statics {"getConnection" driver-manager-connection}]
  (clojure.core/__register-class-statics! "java.sql.DriverManager" statics)
  (clojure.core/__register-class-statics! "DriverManager" statics))

;; A dbspec may name its driver, {:classname "org.sqlite.JDBC"}, and clojure.jdbc
;; does (Class/forName classname) before opening the connection. On the JVM that
;; load is what registers the driver with DriverManager. Here the drivers are
;; registered with register-driver!, which makes every name in :class-names
;; findable, so Class/forName resolves it instead of throwing
;; ClassNotFoundException. A driver nobody registered still throws, which is the
;; answer a caller wants.
