(ns db.datasource
  "Datasources over the native drivers, plain or pooled.

  open-datasource is a connection FACTORY: acquire opens a real connection and
  closing it closes it. pooled-datasource keeps up to :max-size connections
  open in a db.pool and lends them out: closing a borrowed connection gives it
  back, rolled back if it was left in a transaction. Setup that belongs to the
  connection rather than to one borrower (sqlite PRAGMAs, postgres SET ...)
  goes in :init / :init-sql, which run once per physical connection.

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

(defn- make-datasource [spec {:keys [acquire close stats]}]
  (let [t (jolt.host/tagged-table ds-tag)]
    (jolt.host/ref-put! t :spec spec)
    (jolt.host/ref-put! t :closed false)
    (jolt.host/ref-put! t :acquire (fn [timeout-ms]
                                     (when (jolt.host/ref-get t :closed) (throw (closed-error)))
                                     (acquire timeout-ms)))
    (jolt.host/ref-put! t :close (fn [] (jolt.host/ref-put! t :closed true) (close)))
    (jolt.host/ref-put! t :stats stats)
    t))

(defn open-datasource
  "spec -> datasource that opens a connection per acquire and closes it on
  release. The spec is anything jdbc.core/connection accepts (a uri string or a
  dbspec map), or a next.jdbc db-spec; it is validated on first acquire, not
  here."
  [spec]
  (let [spec (normalize-spec spec)]
    (make-datasource spec
                     {:acquire (fn [_] (jc/connection spec))
                      :close   (fn [] nil)
                      :stats   (fn [] {:max-size nil :open nil :idle nil :in-use nil})})))

(defn- jdbc-connector
  "A db.pool/Connector of physical shim connections for `spec`. Each new one
  takes the spec's :read-only / :isolation-level / :schema, then :init-sql and
  :init, and the session state they leave is what every borrower starts from.
  `doomed` holds the connections a borrower changed in a way reset cannot
  undo."
  [spec {:keys [init init-sql]} doomed]
  (reify pool/Connector
    (connect [_]
      (let [phys (shim/connection spec)]
        (try
          (let [setup (shim/lease phys (fn [_] nil))
                c (jc/connection setup (if (map? spec) spec {}))]
            (doseq [sql init-sql] (jc/execute! c sql))
            (when init (init c))
            (when (shim/in-transaction? setup) (shim/rollback! setup))
            (shim/set-session-state! phys (shim/session-state setup))
            phys)
          (catch Throwable e
            (try (.close phys) (catch Exception _ nil))
            (throw e)))))
    (valid? [_ phys] (shim/valid? phys))
    (reset [_ phys]
      (if (contains? @doomed phys)
        (do (swap! doomed disj phys) false)
        (do (when (shim/in-transaction? phys) (shim/rollback! phys))
            true)))
    (destroy [_ phys]
      (swap! doomed disj phys)
      (.close phys))))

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
  open-datasource takes. Options:

    :max-size           most connections open at once (default 10; a driver
                        may cap it, as sqlite does at 1 for :memory:)
    :acquire-timeout-ms how long a borrower waits for a free connection
                        before it throws (default 30000)
    :validate-after-ms  an idle connection older than this is checked before
                        reuse (default 1000)
    :max-idle-ms        close a connection idle this long (default 600000)
    :max-lifetime-ms    close a connection this old (default 1800000);
                        nil for either means no limit
    :init               (fn [conn]) run once on each new connection, with a
                        jdbc.core connection usable by jdbc.core and next.jdbc
    :init-sql           SQL strings run once on each new connection, before
                        :init
    :pool-fn            (fn [connector opts] pool) to put another
                        db.pool/Pool implementation behind the datasource;
                        defaults to db.pool/fixed-pool

  A borrowed connection that is closed in a transaction is rolled back. One
  whose read-only, isolation or schema setting was changed and not put back is
  closed rather than reused."
  ([spec] (pooled-datasource spec {}))
  ([spec opts]
   (let [spec (normalize-spec spec)
         cap (shim/max-pool-size spec)
         opts (cond-> opts cap (update :max-size #(min cap (or % cap))))
         doomed (atom #{})
         p ((or (:pool-fn opts) pool/fixed-pool) (jdbc-connector spec opts doomed) opts)]
     (make-datasource spec
                      {:acquire (fn [timeout-ms]
                                  (let [phys (try (if timeout-ms (pool/acquire p timeout-ms) (pool/acquire p))
                                                  (catch Exception e (throw (pool-error e))))]
                                    ;; what jc/connection builds, without re-applying
                                    ;; the spec's options: setup already did
                                    (with-meta (types/->connection (shim/lease phys #(give-back p doomed phys %)))
                                      {:tx-strategy jc/*default-tx-strategy*})))
                       :close (fn [] (pool/close! p))
                       :stats (fn [] (pool/stats p))}))))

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

(defn stats
  "{:max-size :open :idle :in-use} of a pooled datasource; nil values for a
  plain one, which holds no connections."
  [ds]
  ((jolt.host/ref-get ds :stats)))

(defn spec-of [ds] (jolt.host/ref-get ds :spec))
