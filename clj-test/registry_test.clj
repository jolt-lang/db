(ns registry-test
  "The driver registry in db.jdbc-shim: a pure-Clojure fake driver reached by
  uri prefix and by vendor name, through jdbc.core and next.jdbc. Called from
  jdbc.core-test/-main; shares its check plumbing."
  (:require [db.jdbc-shim :as shim]
            [clojure.string :as str]
            [jdbc.core :as jc]
            [jdbc.proto]
            [next.jdbc :as nj]
            [next.jdbc.sql]))

(defn- fake-driver []
  {:uri-prefixes ["fakedb:"]
   :vendor-names #{"fakedb"}
   :class-names  ["test.FakeDriver"]
   :product-name "FakeDB"
   :isolation    4
   :returning?   false
   :connect      (fn [spec]
                   (when-let [f (and (map? spec) (:fail-connect spec))]
                     (throw (ex-info "fake connect refused"
                                     (if (= f :raw) {} {:jdbc/sql-error true}))))
                   {:spec spec :state (atom {:log [] :ro false})})
   :close        (fn [h] (swap! (:state h) update :log conj :closed) nil)
   :query-raw    (fn [_ sql _] {:labels ["sql"] :rows [[sql]]})
   :update       (fn [_ _ _] 7)
   :execute-any  (fn [_ sql _]
                   {:labels [] :rows [] :count 3
                    :insert-id (if (str/starts-with? (str/lower-case sql) "insert") 41 0)})
   :execute-batch (fn [_ _ groups]
                    (vec (map-indexed (fn [i _] {:labels [] :rows [] :count 1 :insert-id (+ 50 i)}) groups)))
   :max-params   (fn [_] 99)
   :read-only?   (fn [h] (boolean (when (map? (:spec h)) (:read-only (:spec h)))))
   :set-read-only! (fn [h v]
                     (if (and (not v) (map? (:spec h)) (:read-only (:spec h)))
                       (throw (ex-info "read-only connection" {:jdbc/sql-error true}))
                       (swap! (:state h) update :log conj [:ro v]))
                     nil)})

(defn run [check]
  (println "driver registry")
  (shim/register-driver! :fakedb (fake-driver))
  (check "registry: uri prefix reaches the driver" [{:sql "select 1"}]
         (with-open [c (jc/connection "fakedb://x")] (jc/fetch c "select 1")))
  (check "registry: jdbc: prefix is stripped" "FakeDB"
         (with-open [c (jc/connection "jdbc:fakedb://x")]
           (.getDatabaseProductName (.getMetaData (jdbc.proto/connection c)))))
  (check "registry: vendor name in a map reaches the driver" 4
         (with-open [c (jc/connection {:vendor "fakedb"})]
           (.getTransactionIsolation (jdbc.proto/connection c))))
  (check "registry: without an isolation hook the level is recorded" 2
         (with-open [c (jc/connection "fakedb://x")]
           (let [sc (jdbc.proto/connection c)]
             (.setTransactionIsolation sc 2)
             (.getTransactionIsolation sc))))
  (check "registry: a level outside the four is refused" :caught
         (with-open [c (jc/connection "fakedb://x")]
           (try (.setTransactionIsolation (jdbc.proto/connection c) 3) :no
                (catch java.sql.SQLException _ :caught))))
  (shim/register-driver! :fakeiso
                         (assoc (fake-driver)
                                :uri-prefixes ["fakeiso:"] :vendor-names #{"fakeiso"}
                                :set-isolation! (fn [h level in-tx?]
                                                  (swap! (:state h) assoc :iso [level in-tx?]))
                                :get-isolation (fn [h] (first (:iso @(:state h))))))
  (check "registry: isolation hooks see the level and whether a transaction is open" [8 [8 true]]
         (with-open [c (jc/connection "fakeiso://x")]
           (let [sc (jdbc.proto/connection c)]
             (.setAutoCommit sc false)
             (.setTransactionIsolation sc 8)
             [(.getTransactionIsolation sc) (:iso @(:state (jolt.host/ref-get sc :handle)))])))
  (check "registry: max-params" 99
         (with-open [c (jc/connection "fakedb://x")] (shim/max-params (jdbc.proto/connection c))))
  (check "registry: execute-any" 3
         (with-open [c (jc/connection "fakedb://x")] (:count (shim/execute-any (jdbc.proto/connection c) "x" []))))
  (check "registry: batch" [1 1]
         (with-open [c (jc/connection "fakedb://x")] (mapv :count (shim/execute-batch (jdbc.proto/connection c) "x" [[1] [2]]))))
  (check "registry: next.jdbc product name" "FakeDB"
         (let [w (nj/get-connection "fakedb://x")]
           (try (.getDatabaseProductName (.getMetaData w)) (finally (.close w)))))
  (check "registry: read-only? sets the initial flag" true
         (with-open [c (jc/connection {:vendor "fakedb" :read-only true})] (.isReadOnly (jdbc.proto/connection c))))
  (check "registry: set-read-only! refusal is a SQLException and keeps the flag" [:caught true]
         (with-open [c (jc/connection {:vendor "fakedb" :read-only true})]
           (let [sc (jdbc.proto/connection c)]
             [(try (.setReadOnly sc false) :no (catch java.sql.SQLException _ :caught)) (.isReadOnly sc)])))
  (check "registry: a connect failure is a java.sql.SQLException" :caught
         (try (jc/connection {:vendor "fakedb" :fail-connect true}) :no
              (catch java.sql.SQLException _ :caught)))
  (check "registry: a non-sql connect failure passes through unchanged" :ex-info
         (try (jc/connection {:vendor "fakedb" :fail-connect :raw}) :no
              (catch java.sql.SQLException _ :sql)
              (catch clojure.lang.ExceptionInfo _ :ex-info)))
  (shim/register-driver! :fakeerr
                         (let [dup (fn [& _] (throw (ex-info "Duplicate entry '1' for key 'PRIMARY'"
                                                             {:jdbc/sql-error true
                                                              :jdbc/sql-state "23000"
                                                              :jdbc/error-code 1062})))]
                           (assoc (fake-driver)
                                  :uri-prefixes ["fakeerr:"] :vendor-names #{"fakeerr"}
                                  :connect (fn [spec]
                                             (if (and (map? spec) (:fail-connect spec))
                                               (throw (ex-info "Access denied"
                                                               {:jdbc/sql-error true
                                                                :jdbc/sql-state "28000"
                                                                :jdbc/error-code 1045}))
                                               ((:connect (fake-driver)) spec)))
                                  :update dup :execute-any dup :execute-batch dup)))
  (let [codes (fn [e] [(class e) (ex-message e) (.getSQLState e) (.getErrorCode e)])
        dup-msg "Duplicate entry '1' for key 'PRIMARY'"]
    (check "codes: next.jdbc execute! carries SQLState and the vendor code"
           [java.sql.SQLException dup-msg "23000" 1062]
           (try (nj/execute! "fakeerr://x" ["insert into t values (1)"]) :no
                (catch java.sql.SQLException e (codes e))))
    (check "codes: Statement.executeUpdate carries them"
           [java.sql.SQLException dup-msg "23000" 1062]
           (with-open [c (jc/connection "fakeerr://x")]
             (try (.executeUpdate (.createStatement (jdbc.proto/connection c)) "insert into t values (1)") :no
                  (catch java.sql.SQLException e (codes e)))))
    (check "codes: a batch failure is a BatchUpdateException with them"
           [java.sql.BatchUpdateException dup-msg "23000" 1062]
           (try (nj/execute-batch! "fakeerr://x" "insert into t values (?)" [[1] [2]] {}) :no
                (catch java.sql.SQLException e (codes e))))
    (check "codes: Statement.executeBatch carries them"
           [java.sql.BatchUpdateException dup-msg "23000" 1062]
           (with-open [c (jc/connection "fakeerr://x")]
             (let [st (.createStatement (jdbc.proto/connection c))]
               (.addBatch st "insert into t values (1)")
               (try (.executeBatch st) :no
                    (catch java.sql.SQLException e (codes e))))))
    (check "codes: a connect failure carries them"
           [java.sql.SQLException "Access denied" "28000" 1045]
           (try (jc/connection {:vendor "fakeerr" :fail-connect true}) :no
                (catch java.sql.SQLException e (codes e))))
    (check "codes: a driver that sends none answers nil and 0"
           [java.sql.SQLException "fake connect refused" nil 0]
           (try (jc/connection {:vendor "fakedb" :fail-connect true}) :no
                (catch java.sql.SQLException e (codes e)))))
  (check "registry: class names are findable" true (some? (Class/forName "test.FakeDriver")))
  (check "registry: unknown vendor still refused" true
         (try (jc/connection {:vendor "nosuchdb"}) :no
              (catch Exception e (str/includes? (ex-message e) "unsupported vendor"))))
  (check "registry: missing required keys are refused and named" [true true]
         (try (shim/register-driver! :bad (dissoc (fake-driver) :connect :max-params)) :no
              (catch Exception e
                [(str/includes? (ex-message e) ":connect") (str/includes? (ex-message e) ":max-params")])))
  (check "registry: a vector :vendor-names is refused" true
         (try (shim/register-driver! :bad (assoc (fake-driver) :vendor-names ["bad"])) :no
              (catch Exception e (str/includes? (ex-message e) ":vendor-names"))))
  (check "registry: a refused driver leaves no entry" "unsupported vendor for this driver: bad"
         (try (jc/connection {:vendor "bad"}) :no (catch Exception e (ex-message e))))
  (check "registry: unknown string still falls back to sqlite" "SQLite"
         (with-open [c (jc/connection ":memory:")] (.getDatabaseProductName (.getMetaData (jdbc.proto/connection c)))))
  (let [msg (try (jc/connection "nosuch://u:secretpw@h/db") "no error"
                 (catch java.sql.SQLException e (ex-message e)))]
    (check "registry: an unregistered uri scheme is refused by scheme only" [true false]
           [(str/includes? msg "nosuch") (str/includes? msg "secretpw")]))
  (let [msg (try (nj/execute! "mysql://root:secretpw@h/db" ["select 1"]) "no error"
                 (catch java.sql.SQLException e (ex-message e)))]
    (check "registry: next.jdbc on an unregistered mysql uri keeps the password out" [true false]
           [(str/includes? msg "mysql") (str/includes? msg "secretpw")]))
  (let [msg (try (jc/connection "/nonexistent-dir/u:secretpw@h/db") "no error"
                 (catch java.sql.SQLException e (ex-message e)))]
    (check "registry: sqlite open failure on a credential-shaped path does not echo it" false
           (str/includes? msg "secretpw")))
  (doseq [p ["//nohost/db?user=u&password=pwsecret" "nodir9:3306/db?password=pwsecret"]]
    (check (str "registry: sqlite open failure never echoes the string " (subs p 0 7)) [true false]
           (let [msg (try (jc/connection p) "no error"
                          (catch java.sql.SQLException e (ex-message e)))]
             [(str/includes? msg "sqlite open failed") (str/includes? msg "pwsecret")])))
  (check "keys: execute! :return-keys on a non-RETURNING driver" [{:GENERATED_KEY 41}]
         (nj/execute! "fakedb://x" ["insert into t values (1)"] {:return-keys true}))
  (check "keys: execute-one! :return-keys on a non-RETURNING driver" {:GENERATED_KEY 41}
         (nj/execute-one! "fakedb://x" ["insert into t values (1)"] {:return-keys true}))
  (check "keys: no insert-id keeps the update count" {:next.jdbc/update-count 3}
         (nj/execute-one! "fakedb://x" ["update t set a = 1"] {:return-keys true}))
  (check "keys: sql/insert! sends no RETURNING and answers GENERATED_KEY" {:GENERATED_KEY 41}
         (next.jdbc.sql/insert! "fakedb://x" :t {:a 1}))
  (check "keys: execute-batch! :return-generated-keys per group" [{:GENERATED_KEY 50} {:GENERATED_KEY 51}]
         (nj/execute-batch! "fakedb://x" "insert into t values (?)" [[1] [2]] {:return-generated-keys true}))
  (check "keys: insert-multi! sends no RETURNING and answers GENERATED_KEY" [{:GENERATED_KEY 41}]
         (next.jdbc.sql/insert-multi! "fakedb://x" :t [:a] [[1] [2]]))
  (check "keys: clojure.jdbc insert! :returning gets GENERATED_KEY" [{:generated_key 41}]
         (with-open [c (jc/connection "fakedb://x")] (vec (jc/insert! c :t {:a 1} {:returning true}))))
  (check "pg-uri percent-encodes user and password" "postgres://u%40x:p%40ss%2Fw%3Ard%25@h:5432/d"
         (@#'shim/pg-uri {:host "h" :port 5432 :user "u@x" :password "p@ss/w:rd%" :dbname "d"}))
  (check "pg-uri decodes :subname query values before encoding them" "postgres://u:p%40ss@h:5432/db"
         (@#'shim/pg-uri {:subname "//h:5432/db?user=u&password=p%40ss"}))
  (check "pg-uri leaves unreserved characters and encodes UTF-8 bytes" "postgres://a-b._~:%20%C3%A9@h/d"
         (@#'shim/pg-uri {:host "h" :user "a-b._~" :password " \u00e9" :dbname "d"}))
  (when-let [pg-uri (System/getenv "JOLT_TEST_PG_URI")]
    (let [u     (java.net.URI. pg-uri)
          ui    (.getUserInfo u)
          colon (.indexOf ui ":")
          base  {:dbtype "postgresql" :host (.getHost u) :port (.getPort u)
                 :user (subs ui 0 colon) :password (subs ui (inc colon))
                 :dbname (subs (.getPath u) 1)}
          role  "reg_pct_role"
          pw    "p@ss/w:rd%"]
      (nj/execute! base [(str "drop role if exists " role)])
      (nj/execute! base [(str "create role " role " login password '" pw "'")])
      (try
        (check "pg: a role whose password needs encoding connects through a map spec" [{:one 1}]
               (nj/execute! (assoc base :user role :password pw) ["select 1 as one"]))
        (finally
          (nj/execute! base [(str "drop role if exists " role)]))))))
