(ns pool-test
  "Connection pooling: the generic db.pool over a fake Connector, and pooled
  datasources over sqlite through next.jdbc and jdbc.core. Called from
  jdbc.core-test/-main; shares its check plumbing."
  (:require [db.pool :as pool]
            [db.jdbc-shim :as shim]
            [db.datasource :as ds]
            [jdbc.core :as jc]
            [jdbc.proto]
            [next.jdbc :as nj]))

(defn- threw
  "What calling f threw: a db.pool error's kind, :sql-timeout / :sql-closed for
  the SQLException a datasource turns those into, else :threw."
  [f]
  (try (f) :returned
       (catch java.sql.SQLException e
         (get {"08001" :sql-timeout "08003" :sql-closed} (.getSQLState e) :threw))
       (catch Exception e (or (:jdbc/pool (ex-data e)) :threw))))

(defn- fake-connector
  "A Connector whose resources are numbered maps; `log` records every call."
  [log & {:keys [valid? reset fail-connect]}]
  (let [n (atom 0)]
    (reify pool/Connector
      (connect [_]
        (when (and fail-connect (fail-connect)) (throw (ex-info "connect refused" {})))
        (let [r {:id (swap! n inc)}] (swap! log conj [:connect (:id r)]) r))
      (valid? [_ r] (if valid? (valid? r) true))
      (reset [_ r] (swap! log conj [:reset (:id r)]) (if reset (reset r) true))
      (destroy [_ r] (swap! log conj [:destroy (:id r)]) nil))))

(defn- count-of [log k] (count (filter #(= k (first %)) @log)))

(defn- generic-checks [check]
  (println "db.pool over a fake connector")
  (let [log (atom [])
        p (pool/fixed-pool (fake-connector log) {:max-size 2})]
    (dotimes [_ 5] (pool/release p (pool/acquire p)))
    (check "a released resource is reused" 1 (count-of log :connect))
    (check "each release resets the resource" 5 (count-of log :reset))
    (let [a (pool/acquire p) b (pool/acquire p)]
      (check "max-size resources are handed out at once" 2 (count-of log :connect))
      (check "stats while both are out" {:max-size 2 :open 2 :idle 0 :in-use 2}
             (pool/stats p))
      (let [t0 (System/nanoTime)]
        (check "acquire past max-size times out" :timeout
               (threw #(pool/acquire p 50)))
        (check "the timeout is honoured" true
               (< 40 (quot (- (System/nanoTime) t0) 1000000) 1000)))
      (let [waiter (future (pool/acquire p 2000))]
        (Thread/sleep 30)
        (pool/release p a)
        (check "a release hands the resource to a waiting acquire" a (deref waiter 2000 :hung))
        (pool/release p @waiter))
      (pool/release p b))
    (check "stats once everything is back" {:max-size 2 :open 2 :idle 2 :in-use 0}
           (pool/stats p))
    (pool/close! p)
    (check "close! destroys the idle resources" 2 (count-of log :destroy))
    (check "acquire after close! throws" :closed (threw #(pool/acquire p))))

  (let [log (atom [])
        p (pool/fixed-pool (fake-connector log :reset (constantly false)) {:max-size 1})]
    (pool/release p (pool/acquire p))
    (pool/release p (pool/acquire p))
    (check "a resource reset refuses is destroyed, not reused" [2 2]
           [(count-of log :connect) (count-of log :destroy)]))

  (let [log (atom [])
        p (pool/fixed-pool (fake-connector log :reset (fn [_] (throw (ex-info "boom" {}))))
                           {:max-size 1})]
    (pool/release p (pool/acquire p))
    (check "a reset that throws destroys the resource and frees its slot" {:max-size 1 :open 0 :idle 0 :in-use 0}
           (pool/stats p)))

  (let [log (atom [])
        p (pool/fixed-pool (fake-connector log :valid? #(not= 1 (:id %)))
                           {:max-size 1 :validate-after-ms 0})]
    (pool/release p (pool/acquire p))
    (check "an idle resource that fails valid? is replaced" 2 (:id (pool/acquire p)))
    (check "and destroyed" 1 (count-of log :destroy)))

  (let [log (atom [])
        p (pool/fixed-pool (fake-connector log) {:max-size 1 :max-lifetime-ms 20})]
    (pool/release p (pool/acquire p))
    (Thread/sleep 40)
    (check "a resource past max-lifetime is replaced on acquire" 2 (:id (pool/acquire p))))

  (let [log (atom [])
        p (pool/fixed-pool (fake-connector log) {:max-size 1 :max-idle-ms 20})]
    (pool/release p (pool/acquire p))
    (Thread/sleep 40)
    (check "a resource idle past max-idle is replaced on acquire" 2 (:id (pool/acquire p))))

  (let [log (atom [])
        fail (atom true)
        p (pool/fixed-pool (fake-connector log :fail-connect #(deref fail)) {:max-size 1})]
    (check "a failed connect throws" :threw (threw #(pool/acquire p 50)))
    (reset! fail false)
    (check "a failed connect does not leak the slot" 1 (:id (pool/acquire p 50))))

  (let [log (atom [])
        p (pool/fixed-pool (fake-connector log) {:max-size 1})
        r (pool/acquire p)]
    (pool/close! p)
    (pool/release p r)
    (check "a resource returned after close! is destroyed" 1 (count-of log :destroy)))

  (let [log (atom [])
        p (pool/fixed-pool (fake-connector log) {:max-size 3})
        done (doall (for [_ (range 6)]
                      (future (dotimes [_ 30]
                                (let [r (pool/acquire p 5000)]
                                  (Thread/sleep 1)
                                  (pool/release p r)))
                              :ok)))]
    (check "concurrent borrowers all finish" (repeat 6 :ok) (map #(deref % 10000 :hung) done))
    (check "and never open more than max-size" true (<= (count-of log :connect) 3))
    (check "every resource came back" 0 (:in-use (pool/stats p)))))

(defn- tmp-db [nm]
  (let [f (str (System/getProperty "java.io.tmpdir") "/jolt-db-pool-" nm ".db")]
    (.delete (java.io.File. f))
    f))

(defn- sqlite-checks [check]
  (println "pooled datasources over sqlite")
  (let [inits (atom 0)
        d (ds/pooled-datasource {:dbtype "sqlite" :dbname (tmp-db "a")}
                                {:max-size 2
                                 :init (fn [c] (swap! inits inc)
                                         (nj/execute! c ["pragma busy_timeout = 2000"]))
                                 :init-sql ["pragma cache_size = -1234"]})]
    (check "a pooled datasource answers instance? DataSource" true
           (instance? javax.sql.DataSource d))
    (nj/execute! d ["create table t (id integer primary key, x integer)"])
    (dotimes [i 20] (nj/execute! d ["insert into t (x) values (?)" i]))
    (check "operations on a pooled datasource share one connection" 1 @inits)
    (check ":init-sql ran on the connection" {:cache_size -1234}
           (nj/execute-one! d ["pragma cache_size"]))
    (check ":init ran on the connection" {:timeout 2000}
           (nj/execute-one! d ["pragma busy_timeout"]))
    (check "the connection went back to the pool" {:max-size 2 :open 1 :idle 1 :in-use 0}
           (ds/stats d))

    (with-open [c (nj/get-connection d)]
      (nj/execute! c ["BEGIN"])
      (nj/execute! c ["insert into t (x) values (100)"]))
    (check "a transaction left open by a raw BEGIN is rolled back on return" []
           (nj/execute! d ["select x from t where x = 100"]))

    (let [c (ds/acquire d)
          sc (jdbc.proto/connection c)]
      (.setAutoCommit sc false)
      (jc/execute! c "insert into t (x) values (101)")
      (.close c)
      (check "a connection closed with autocommit off is rolled back" []
             (nj/execute! d ["select x from t where x = 101"]))
      (check "a returned connection reads as closed" true (.isClosed sc))
      (check "using a returned connection throws" :threw
             (threw #(jc/fetch c "select 1 as one"))))

    (nj/with-transaction [tx d]
      (nj/execute! tx ["insert into t (x) values (102)"]))
    (check "with-transaction on a pooled datasource commits" [{:x 102}]
           (nj/execute! d ["select x from t where x = 102"]))

    (with-open [c (jc/connection d)]
      (jc/atomic c (jc/execute! c "insert into t (x) values (103)")))
    (check "jdbc.core atomic on a pooled connection commits" [{:x 103}]
           (with-open [c (jc/connection d)] (jc/fetch c "select x from t where x = 103")))

    (check "jdbc.core/fetch on a pooled datasource gives its connection back" [[{:x 103}] 0]
           [(jc/fetch d "select x from t where x = 103") (:in-use (ds/stats d))])
    (check "jdbc.core/execute! on a pooled datasource gives its connection back" 0
           (do (jc/execute! d "update t set x = x where x = 103") (:in-use (ds/stats d))))
    (check "a plan stopped early gives its connection back" [0 0]
           [(reduce (fn [_ row] (reduced (:x row))) nil (nj/plan d ["select 0 as x from t"]))
            (:in-use (ds/stats d))])

    (let [before @inits]
      (with-open [c (ds/acquire d)]
        (.setReadOnly (jdbc.proto/connection c) true))
      (nj/execute! d ["select 1"])
      (check "a connection left read-only is discarded, not reused" (inc before) @inits))

    (let [a (ds/acquire d) b (ds/acquire d)]
      (check "a pooled datasource gives out max-size connections, then throws SQLException" :sql-timeout
             (threw #(ds/acquire d 50)))
      (.close a) (.close b))

    (let [results (doall (for [i (range 6)]
                           (future (dotimes [j 20]
                                     (nj/execute! d ["insert into t (x) values (?)" (+ 1000 (* 100 i) j)]))
                                   :ok)))]
      (check "concurrent writers through the pool all finish" (repeat 6 :ok)
             (map #(deref % 20000 :hung) results))
      (check "and every write landed" {:n 120}
             (nj/execute-one! d ["select count(*) as n from t where x >= 1000"])))

    (ds/close-datasource d)
    (check "close-datasource closes the pool" {:max-size 2 :open 0 :idle 0 :in-use 0}
           (ds/stats d))
    (check "acquire after close-datasource throws SQLException" :sql-closed
           (threw #(nj/execute! d ["select 1"]))))

  (let [d (ds/pooled-datasource "sqlite::memory:" {:max-size 8})]
    (nj/execute! d ["create table m (x integer)"])
    (nj/execute! d ["insert into m values (1)"])
    (check "a pooled :memory: database is one connection, so it persists" [{:x 1}]
           (nj/execute! d ["select x from m"]))
    (check "its pool is capped at one" 1 (:max-size (ds/stats d)))
    (ds/close-datasource d))

  (let [made (atom nil)
        d (ds/pooled-datasource {:dbtype "sqlite" :dbname ":memory:"}
                                {:pool-fn (fn [connector opts]
                                            (reset! made opts)
                                            (pool/fixed-pool connector opts))})]
    (check ":pool-fn builds the pool" [{:one 1}] (nj/execute! d ["select 1 as one"]))
    (check ":pool-fn is handed the options" true (map? @made))
    (ds/close-datasource d))

  (check "the plain datasource still opens per call" {:max-size nil :open nil :idle nil :in-use nil}
         (ds/stats (ds/open-datasource "sqlite::memory:"))))

(defn- hook-driver
  "A pure-Clojure driver whose handle records the SQL it ran, with the pool
  hooks a third-party driver registers."
  []
  (let [run! (fn [h sql]
               (swap! (:log h) conj sql)
               (case sql
                 "BEGIN" (reset! (:tx h) true)
                 ("COMMIT" "ROLLBACK") (reset! (:tx h) false)
                 nil))]
    {:uri-prefixes ["pooldb:"] :vendor-names #{"pooldb"} :product-name "PoolDB"
     :isolation 2 :returning? false
     :connect (fn [spec] {:spec spec :log (atom []) :tx (atom false) :alive (atom true)})
     :close (fn [h] (swap! (:log h) conj :closed) nil)
     :query-raw (fn [h sql _] (run! h sql) {:labels ["one"] :rows [[1]]})
     :update (fn [h sql _] (run! h sql) 0)
     :execute-any (fn [h sql _] (run! h sql) {:labels [] :rows [] :count 0})
     :execute-batch (fn [_ _ groups] (mapv (constantly {:labels [] :rows [] :count 1}) groups))
     :max-params (fn [_] 100)
     :valid? (fn [h] @(:alive h))
     :in-transaction? (fn [h] @(:tx h))
     :max-pool-size (fn [spec] (when (clojure.string/includes? spec "single") 1))}))

(defn- driver-hook-checks [check]
  (println "pooling a registered driver through its hooks")
  (shim/register-driver! :pooldb (hook-driver))
  (let [d (ds/pooled-datasource "pooldb:x" {:max-size 3 :validate-after-ms 0})
        handle (fn [c] (jolt.host/ref-get (jdbc.proto/connection c) :handle))
        h (with-open [c (ds/acquire d)]
            (nj/execute! c ["BEGIN"])
            (handle c))]
    (check ":in-transaction? lets the pool roll back a raw BEGIN" ["BEGIN" "ROLLBACK"] @(:log h))
    (reset! (:alive h) false)
    (let [h2 (with-open [c (ds/acquire d)] (handle c))]
      (check ":valid? false replaces the idle connection" false (identical? h h2))
      (check "and closes the dead one" :closed (last @(:log h))))
    (check ":max-pool-size is not asked for a spec it does not cap" 3 (:max-size (ds/stats d)))
    (ds/close-datasource d))
  (let [d (ds/pooled-datasource "pooldb:single" {:max-size 5})]
    (check ":max-pool-size caps the pool" 1 (:max-size (ds/stats d)))
    (ds/close-datasource d)))

(defn- pg-checks [check pg-uri]
  (println "pooled datasources over postgres")
  (let [d (ds/pooled-datasource pg-uri {:max-size 2 :validate-after-ms 0
                                        :init-sql ["SET application_name = 'jolt-pool'"]})
        pid #(:pid (nj/execute-one! d ["select pg_backend_pid() as pid"]))
        p1 (pid)]
    (check "operations on a pooled postgres datasource share one backend" p1 (pid))
    (check ":init-sql set the session" {:application_name "jolt-pool"}
           (nj/execute-one! d ["show application_name"]))
    (nj/execute! d ["drop table if exists pool_t"])
    (nj/execute! d ["create table pool_t (x integer)"])
    (with-open [c (nj/get-connection d)]
      (nj/execute! c ["BEGIN"])
      (nj/execute! c ["insert into pool_t values (1)"]))
    (check "a raw BEGIN left open is rolled back on return" []
           (nj/execute! d ["select x from pool_t"]))
    (check "and the backend is reused afterwards" p1 (pid))
    (with-open [c (ds/acquire d)]
      (.setTransactionIsolation (jdbc.proto/connection c) 8))
    (check "a connection left at another isolation is not reused" true (not= p1 (pid)))
    (let [p2 (pid)]
      (with-open [c (nj/get-connection pg-uri)]
        (nj/execute! c ["select pg_terminate_backend(?)" p2]))
      (Thread/sleep 100)
      (check "a backend that died while idle is replaced" true
             (let [p3 (pid)] (and (some? p3) (not= p2 p3)))))
    (nj/execute! d ["drop table pool_t"])
    (ds/close-datasource d)))

(defn run [check]
  (generic-checks check)
  (sqlite-checks check)
  (driver-hook-checks check)
  (when-let [pg-uri (System/getenv "JOLT_TEST_PG_URI")]
    (pg-checks check pg-uri)))
