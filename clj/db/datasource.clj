(ns db.datasource
  "Datasources over the native drivers, plain or pooled.

  open-datasource is a connection FACTORY: acquire opens a real connection and
  closes it. pooled-datasource keeps connections open in a db.pool and lends
  them out: closing a borrowed connection gives it back, rolled back if it was
  left in a transaction. Its pool options are HikariCP's, down to the names
  (db.pool/defaults), and the ones that are about connections rather than the
  pool are listed under pooled-datasource. Setup that belongs to the connection
  rather than to one borrower (sqlite PRAGMAs, postgres SET ...) goes in :init
  / :connection-init-sql, which run once per physical connection.

  Both answer instance? javax.sql.DataSource. next.jdbc/get-datasource passes a
  datasource through, and every next.jdbc and jdbc.core operation accepts one
  where it accepts a connection, borrowing a connection for the call."
  (:require [clojure.string :as str]
            [db.jdbc-shim :as shim]
            [db.pool :as pool]
            [jdbc.core :as jc]
            [jdbc.proto :as proto]
            [jdbc.types :as types]))

(def ^:private ds-tag :db/datasource)

(defn normalize-spec
  "Map a next.jdbc-style db-spec onto what jdbc.core/connection accepts (a uri
  string or a {:vendor :name ...} map). Passes through strings and specs that
  jdbc.core already understands."
  [spec]
  (cond
    (string? spec) spec
    (map? spec)
    (cond
      (:connection-uri spec) (:connection-uri spec)
      (:jdbcUrl spec)        (str/replace-first (:jdbcUrl spec) "jdbc:" "")
      (:dbtype spec)         (-> spec
                                 (dissoc :dbtype :dbname :subname)
                                 (assoc :vendor (:dbtype spec)
                                        :name   (or (:dbname spec) (:name spec) (:subname spec))))
      :else                  spec)
    :else spec))

(defn- redact-uri [s]
  (-> s
      (str/replace #"(://[^/:@?#]*:)[^@/?#]*@" "$1****@")
      (str/replace #"(?i)(password=)[^&;]*" "$1****")))

(defn- password-key? [k]
  (and (or (keyword? k) (string? k)) (= "password" (str/lower-case (name k)))))

(defn- redact
  "The spec with every password masked, for printing: toString and error data
  end up in logs."
  [spec]
  (cond (string? spec) (redact-uri spec)
        (map? spec)    (reduce-kv (fn [m k v]
                                    (assoc m k (cond (password-key? k) "****"
                                                     :else             (redact v))))
                                  {} spec)
        :else          spec))

(clojure.core/__register-class-methods! ds-tag
  ;; JDBC's DataSource.getConnection answers a java.sql.Connection, which is
  ;; what clojure.jdbc's (jdbc/connection ds) expects to wrap
  {"getConnection" (fn [self] (proto/connection ((jolt.host/ref-get self :acquire) nil)))
   "close"         (fn [self] ((jolt.host/ref-get self :close)) nil)
   "isClosed"      (fn [self] (boolean (jolt.host/ref-get self :closed)))
   "toString"      (fn [self] (str "db.datasource[" (pr-str (redact (jolt.host/ref-get self :spec))) "]"))})

;; a datasource answers instance? javax.sql.DataSource, which is how library
;; code (next.jdbc itself, HugSQL, ...) distinguishes it from a connection.
(clojure.core/__register-instance-check!
  (fn [cn val]
    (if (and (= cn "javax.sql.DataSource")
             (jolt.host/table? val)
             (= (jolt.host/ref-get val :jolt/type) ds-tag))
      true
      nil)))

;; and dispatches as one, so clojure.jdbc's IConnection arm for DataSource
;; (written against the imported simple name) fires for (jdbc/connection ds)
(jolt.host/register-class-supers! "javax.sql.DataSource" [])
(clojure.core/__register-class!
  (fn [x] (and (jolt.host/table? x) (= (jolt.host/ref-get x :jolt/type) ds-tag)))
  (fn [_] "javax.sql.DataSource")
  (fn [_] ["javax.sql.DataSource" "DataSource"]))

(defn datasource? [x]
  (and (jolt.host/table? x) (= (jolt.host/ref-get x :jolt/type) ds-tag)))

;; SQLStates for the pool's own failures: 08001, the client could not get a
;; connection, for a borrower that timed out; 08003, the connection does not
;; exist, for a closed datasource or pool.
(defn- closed-error []
  (java.sql.SQLException. "datasource is closed" "08003" 0))

(defn- pool-error
  "A db.pool failure as the SQLException a JDBC caller catches."
  [e]
  (case (:jdbc/pool (ex-data e))
    :timeout (java.sql.SQLException. (ex-message e) "08001" 0)
    :closed  (closed-error)
    e))

(def ^:private no-pool
  "What a plain datasource answers for what only a pool has."
  {:stats (fn [ds]
            {:pool-name nil :maximum-pool-size nil :minimum-idle nil
             :open nil :idle nil :in-use nil :validating nil :waiting nil
             :suspended false :closed (jolt.host/ref-get ds :closed)})
   :metrics (fn [ds] (assoc ((:stats no-pool) ds) :housekeeping false))
   :pool-name (fn [_] nil)
   :suspended? (fn [_] false)
   :suspend! (fn [_]
               (throw (ex-info "a plain datasource has no pool to suspend"
                               {:jdbc/sql-error true :jdbc/pool :suspension})))
   :resume! (fn [_] false)})

(defn- make-datasource
  "The datasource table over spec and its pool's answers: (fn [ds]) each, save
  :acquire, which takes a timeout."
  [spec {:keys [acquire close stats metrics pool-name suspended? suspend! resume!]}]
  (let [t (jolt.host/tagged-table ds-tag)]
    (jolt.host/ref-put! t :spec spec)
    (jolt.host/ref-put! t :closed false)
    (jolt.host/ref-put! t :acquire (fn [timeout-ms]
                                     (when (jolt.host/ref-get t :closed) (throw (closed-error)))
                                     (acquire timeout-ms)))
    (jolt.host/ref-put! t :close (fn [] (jolt.host/ref-put! t :closed true) (close)))
    (doseq [[k f] [[:stats stats] [:metrics metrics] [:pool-name pool-name]
                   [:suspended? suspended?] [:suspend! suspend!] [:resume! resume!]]]
      (jolt.host/ref-put! t k f))
    t))

(defn open-datasource
  "spec -> datasource that opens a connection per acquire and closes it on
  release. The spec is anything jdbc.core/connection accepts (a uri string or a
  dbspec map), or a next.jdbc db-spec; it is validated on first acquire, not
  here."
  [spec]
  (let [spec (normalize-spec spec)]
    (make-datasource spec
                     (merge no-pool
                            {:acquire (fn [_] (jc/connection spec))
                             :close   (fn [] nil)}))))

(def datasource-option-keys
  "The pooled-datasource options that are about connections rather than the
  pool. Every other option is the pool's (db.pool/option-keys)."
  #{:pool-fn
    :connection-init-sql
    :init
    :connection-test-query
    :auto-commit
    :read-only
    :transaction-isolation})

(def isolation-levels
  "The transaction isolation levels, by the keyword jdbc.core takes and by the int
  java.sql.Connection names."
  {:none 0 :read-uncommitted 1 :read-committed 2 :repeatable-read 4 :serializable 8})

(defn- isolation-level
  "The int for a :transaction-isolation: the int itself, a keyword such as
  :serializable, or a java.sql.Connection constant's name such as
  \"TRANSACTION_SERIALIZABLE\". nil for anything else."
  [v]
  (cond
    (contains? (set (vals isolation-levels)) v) v
    (contains? isolation-levels v)             (isolation-levels v)
    (string? v)  (isolation-levels
                  (keyword (-> v
                               (str/replace-first "TRANSACTION_" "")
                               str/lower-case
                               (str/replace "_" "-"))))
    :else nil))

(defn- sql-list? [v]
  (or (string? v) (and (sequential? v) (every? string? v))))

(def ^:private datasource-value-checks
  {:pool-fn ifn?
   :connection-init-sql sql-list?
   :init ifn?
   :connection-test-query string?
   :auto-commit boolean?
   :read-only boolean?
   :transaction-isolation #(some? (isolation-level %))})

(defn check-options
  "Throw IllegalArgumentException unless every key of `opts` is the pool's
  (db.pool/option-keys) or one of datasource-option-keys, with a value of the
  right shape; nil is as good as leaving one of the latter out. A key renamed
  before 0.7.0 is reported with its new name. With a :pool-fn, any other key is
  passed on to it. The pool's own options are checked by the pool. Returns nil."
  [opts]
  (doseq [[k v] opts]
    (when-not (or (contains? datasource-option-keys k) (contains? pool/option-keys k)
                  (and (:pool-fn opts) (not (contains? pool/renamed-options k))))
      (throw (IllegalArgumentException.
              (str "unknown datasource option " k
                   (when-let [now (pool/renamed-options k)] (str ": renamed to " now))))))
    (when-let [ok (datasource-value-checks k)]
      (when-not (or (nil? v) (ok v))
        (throw (IllegalArgumentException. (str k " has an invalid value: " (pr-str v)))))))
  nil)

(defn- run-sql
  "Run sql on the physical connection phys, through a lease that gives nothing
  back: for the pool's own use of a connection it holds."
  [phys sql]
  (jc/execute! (jc/connection (shim/lease phys (fn [_] nil))) sql))

(defn- jdbc-connector
  "A db.pool/Connector of physical shim connections for `spec`. Each new one
  takes the spec's :read-only / :isolation-level / :schema and the pool's
  :read-only and :transaction-isolation, then :connection-init-sql and :init,
  and the session state they leave is what every borrower starts from.
  `doomed` holds the connections a borrower changed in a way reset cannot
  undo."
  [spec {:keys [init connection-init-sql connection-test-query read-only transaction-isolation]} doomed]
  (let [setup-opts (cond-> (if (map? spec) spec {})
                     (some? read-only) (assoc :read-only read-only))
        init-sql (if (string? connection-init-sql) [connection-init-sql] connection-init-sql)]
    (reify pool/Connector
      (connect [_]
        (let [phys (shim/connection spec)]
          (try
            (let [setup (shim/lease phys (fn [_] nil))
                  c (jc/connection setup setup-opts)]
              ;; after jdbc.core, so the pool's level wins over the spec's
              (when transaction-isolation
                (.setTransactionIsolation setup (isolation-level transaction-isolation)))
              (doseq [sql init-sql] (jc/execute! c sql))
              (when init (init c))
              (when (shim/in-transaction? setup) (shim/rollback! setup))
              (shim/set-session-state! phys (shim/session-state setup))
              phys)
            (catch Throwable e
              (try (.close phys) (catch Exception _ nil))
              (throw e)))))
      (valid? [_ phys]
        (if connection-test-query
          (try (run-sql phys connection-test-query) true (catch Exception _ false))
          (shim/valid? phys)))
      (reset [_ phys]
        (if (contains? @doomed phys)
          (do (swap! doomed disj phys) false)
          (do (when (shim/in-transaction? phys) (shim/rollback! phys))
              true)))
      (destroy [_ phys]
        (swap! doomed disj phys)
        (.close phys)))))

(defn- give-back
  "Close handler of a lease on `phys`: roll back what the borrower left open,
  doom the connection if its session settings no longer match the ones it was
  set up with, and return it to the pool."
  [p doomed phys lease]
  (try
    (when (shim/in-transaction? lease) (shim/rollback! lease))
    (when (not= (shim/session-state lease) (shim/session-state phys))
      (swap! doomed conj phys))
    (catch Exception _ (swap! doomed conj phys)))
  (pool/release p phys))

(defn pooled-datasource
  "spec, opts -> a datasource that pools its connections. The spec is what
  open-datasource takes.

  The pool's options are db.pool's, by HikariCP's names: :pool-name,
  :maximum-pool-size, :minimum-idle, :connection-timeout, :validation-timeout,
  :idle-timeout, :max-lifetime, :keepalive-time, :leak-detection-threshold,
  :validate-after-ms, :housekeeping-period-ms, :allow-pool-suspension,
  :on-leak and :metrics-tracker (see db.pool/fixed-pool). The options about
  the connections the pool hands out:

    :pool-fn               (fn [connector opts] pool) to put another
                           db.pool/Pool implementation behind the
                           datasource; defaults to db.pool/fixed-pool
    :connection-init-sql   SQL string, or vector of them, run once on each
                           new connection
    :init                  (fn [conn]) run once on each new connection, after
                           :connection-init-sql, with a connection jdbc.core
                           and next.jdbc both accept
    :connection-test-query SQL that proves a connection is still alive, asked
                           instead of the driver's own check
    :auto-commit           whether a borrowed connection starts in autocommit
                           (true); false starts it in a transaction
    :read-only             whether a borrowed connection starts read-only
    :transaction-isolation the level a borrowed connection starts at:
                           :serializable, 8, \"TRANSACTION_SERIALIZABLE\", ...

  A borrowed connection that is closed in a transaction is rolled back. One
  whose read-only, isolation or schema setting was changed and not put back is
  closed rather than reused. An option is refused by name: one from before
  0.7.0 with what it is called now."
  ([spec] (pooled-datasource spec {}))
  ([spec opts]
   (let [spec (normalize-spec spec)
         _ (check-options opts)
         cap (shim/max-pool-size spec)
         ;; a driver's cap, as sqlite's one for a :memory: database, bounds
         ;; both sizes; it is the driver's limit, not a mistake to refuse
         pool-opts (cond-> (apply dissoc opts datasource-option-keys)
                     cap (update :maximum-pool-size #(if % (min % cap) cap))
                     (and cap (:minimum-idle opts)) (update :minimum-idle min cap))
         doomed (atom #{})
         p ((or (:pool-fn opts) pool/fixed-pool) (jdbc-connector spec opts doomed) pool-opts)
         auto-commit (get opts :auto-commit true)]
     (make-datasource spec
                      {:acquire (fn [timeout-ms]
                                  (let [phys (try (if timeout-ms (pool/acquire p timeout-ms) (pool/acquire p))
                                                  (catch Exception e (throw (pool-error e))))
                                        ;; what jc/connection builds, without re-applying
                                        ;; the spec's options: setup already did
                                        lease (shim/lease phys #(give-back p doomed phys %))]
                                    (when (false? auto-commit)
                                      (try (.setAutoCommit lease false)
                                           (catch Exception e (.close lease) (throw e))))
                                    (with-meta (types/->connection lease)
                                      {:tx-strategy jc/*default-tx-strategy*})))
                       :close (fn [] (pool/close! p))
                       :stats (fn [_] (pool/stats p))
                       :metrics (fn [_] (pool/metrics p))
                       :pool-name (fn [_] (pool/pool-name p))
                       :suspended? (fn [_] (pool/suspended? p))
                       :suspend! (fn [_] (pool/suspend! p))
                       :resume! (fn [_] (pool/resume! p))}))))

(defn acquire
  "A jdbc.core connection from the datasource. Close it (or release it) when
  done: a pooled datasource gets it back, a plain one closes it. timeout-ms
  bounds the wait for a pooled connection."
  ([ds] ((jolt.host/ref-get ds :acquire) nil))
  ([ds timeout-ms] ((jolt.host/ref-get ds :acquire) timeout-ms)))

(defn release
  "Give a connection back to the datasource it came from."
  [_ds conn]
  (.close conn)
  nil)

(defn close-datasource
  "Stop further acquires. A pooled datasource closes its idle connections now
  and the borrowed ones as they come back; a plain one leaves connections
  already handed out alone."
  [ds]
  ((jolt.host/ref-get ds :close))
  nil)

(defn closed?
  "Whether close-datasource has run on ds."
  [ds]
  (boolean (jolt.host/ref-get ds :closed)))

(defn running?
  "Whether ds is still handing out connections."
  [ds]
  (not (closed? ds)))

(defn suspended?
  "Whether a pooled datasource is lending nothing until resume!."
  [ds]
  (boolean ((jolt.host/ref-get ds :suspended?) ds)))

(defn suspend!
  "Stop a pooled datasource lending connections until resume!. The pool has to
  allow it (:allow-pool-suspension). Answers whether it is suspended."
  [ds]
  (boolean ((jolt.host/ref-get ds :suspend!) ds)))

(defn resume!
  "Lend again after suspend!, waking the borrowers that waited. Answers
  whether the datasource is still suspended."
  [ds]
  (boolean ((jolt.host/ref-get ds :resume!) ds)))

(defn stats
  "db.pool/stats of a pooled datasource, {:pool-name :maximum-pool-size
  :minimum-idle :open :idle :in-use :validating :waiting :suspended :closed};
  nil values for the counts of a plain one, which holds no connections."
  [ds]
  ((jolt.host/ref-get ds :stats) ds))

(defn metrics
  "db.pool/metrics of a pooled datasource: its stats, :housekeeping and the
  counters. A plain one answers its stats with :housekeeping false."
  [ds]
  ((jolt.host/ref-get ds :metrics) ds))

(defn pool-name
  "The name of a pooled datasource's pool; nil for a plain one."
  [ds]
  ((jolt.host/ref-get ds :pool-name) ds))

(defn spec-of [ds] (jolt.host/ref-get ds :spec))
