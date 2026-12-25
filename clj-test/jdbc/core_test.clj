(ns jdbc.core-test
  ;; db.jdbc first: it registers the java.sql shim, which clojure.jdbc's
  ;; namespaces resolve against as they compile, and points connection
  ;; construction at the native drivers. jdbc.core below is the published
  ;; clojure.jdbc running on top of it.
  (:require [db.jdbc]
            [next-jdbc-test]
            [registry-test]
            [pool-test]
            [jdbc.core :as jdbc]
            ;; the placeholder rewriter lives in the pg driver; requiring it here
            ;; lets the sqlite-only run cover the lexer table. Loading db.pg does
            ;; not need libpq present, only calling into it does.
            [db.pg]))

(def failures (atom 0))

(defn check [label expected actual]
  (if (= expected actual)
    (println "  ok  " label)
    (do (swap! failures inc)
        (println "  FAIL" label "— expected" (pr-str expected) "got" (pr-str actual)))))

(defn -main [& _]
  (println "jdbc.core over sqlite (:memory:)")
  (with-open [conn (jdbc/connection "sqlite::memory:")]
    (check "execute! ddl" 0
           (jdbc/execute! conn "create table person (id integer primary key, name text, zip integer)"))
    ;; clojure.jdbc's insert! returns one result per row. Without :returning the
    ;; shim hands back an empty generated-keys set, so each row reports its update
    ;; count, which is how the API behaves on a driver with no generated keys.
    (check "insert! returns a result per row" '(1)
           (jdbc/insert! conn :person {:name "ada" :zip 94546}))
    (check "insert-multi! returns a result per row" '(1 1)
           (jdbc/insert-multi! conn :person [{:name "grace" :zip 94546}
                                             {:name "alan" :zip 10001}]))
    (check "insert! :returning gives the inserted row" {:id 4 :name "edsger" :zip 1}
           (first (jdbc/insert! conn :person {:name "edsger" :zip 1} {:returning true})))
    (jdbc/delete! conn :person ["name = ?" "edsger"])
    ;; clojure.jdbc hands the column names to prepareStatement as a String[],
    ;; which is not sequential?; it used to be dropped and the insert reported
    ;; its update count instead of the key.
    (check "insert! :returning [:id] gives the generated id" '({:id 4})
           (jdbc/insert! conn :person {:name "barbara" :zip 2} {:returning [:id]}))
    (jdbc/delete! conn :person ["name = ?" "barbara"])
    (check "fetch sqlvec with params" [{:id 1 :name "ada" :zip 94546}]
           (jdbc/fetch conn ["select * from person where name = ?" "ada"]))
    (check "fetch-one" {:id 3 :name "alan" :zip 10001}
           (jdbc/fetch-one conn ["select * from person where zip = ?" 10001]))
    (check "fetch plain string" 3
           (count (jdbc/fetch conn "select * from person")))
    (check "SQL errors catch java.sql.SQLException" :caught
           (try
             (jdbc/fetch conn "select * from missing_table")
             (catch java.sql.SQLException _ :caught)))
    (check "SQL errors still catch Exception" :caught
           (try
             (jdbc/fetch conn "select * from missing_table")
             (catch Exception _ :caught)))
    (jdbc/execute! conn "create table payload (id integer primary key, content blob not null)")
    (doseq [[label payload] [["embedded NULs" (byte-array [65 0 66 0 67])]
                             ["non-UTF-8 bytes" (byte-array [-1 -2])]
                             ["empty payload" (byte-array [])]]]
      (let [id (:id (first (jdbc/insert! conn :payload {:content payload}
                                         {:returning true})))
            actual (:content
                    (jdbc/fetch-one conn
                                    ["select content from payload where id = ?" id]))]
        (check (str "BLOB " label " returns bytes") true (bytes? actual))
        (check (str "BLOB " label " round-trips") (vec payload) (vec actual))))
    (check "update! rows affected" 2
           (jdbc/update! conn :person {:zip 94540} ["zip = ?" 94546]))
    (check "update applied" 2
           (count (jdbc/fetch conn ["select * from person where zip = ?" 94540])))
    (check "delete! rows affected" 1
           (jdbc/delete! conn :person ["name = ?" "alan"]))

    (println "transactions")
    (jdbc/atomic conn
      (jdbc/insert! conn :person {:name "tx" :zip 1}))
    (check "atomic commits" 1
           (count (jdbc/fetch conn ["select * from person where name = ?" "tx"])))
    (check "atomic rolls back on throw" :threw
           (try (jdbc/atomic conn
                  (jdbc/insert! conn :person {:name "boom" :zip 2})
                  (throw (ex-info "no" {})))
                (catch Throwable _ :threw)))
    (check "rollback discarded the insert" 0
           (count (jdbc/fetch conn ["select * from person where name = ?" "boom"])))
    (jdbc/atomic conn
      (jdbc/insert! conn :person {:name "outer" :zip 3})
      (try (jdbc/atomic conn
             (jdbc/insert! conn :person {:name "inner" :zip 4})
             (throw (ex-info "inner-only" {})))
           (catch Throwable _ nil)))
    (check "nested savepoint: outer survives" 1
           (count (jdbc/fetch conn ["select * from person where name = ?" "outer"])))
    (check "nested savepoint: inner rolled back" 0
           (count (jdbc/fetch conn ["select * from person where name = ?" "inner"])))
    (jdbc/atomic conn
      (jdbc/insert! conn :person {:name "marked" :zip 5})
      (jdbc/set-rollback! conn))
    (check "set-rollback! discards the block" 0
           (count (jdbc/fetch conn ["select * from person where name = ?" "marked"]))))

  ;; a thread waiting inside sqlite (here on another connection's write lock,
  ;; under busy_timeout) must not stop the collector for the others
  (println "sqlite waits leave other threads running")
  (let [f (str "/tmp/jolt-busy-" (System/currentTimeMillis) ".db")]
    (with-open [holder (jdbc/connection {:vendor "sqlite" :name f})
                waiter (jdbc/connection {:vendor "sqlite" :name f})]
      (jdbc/execute! holder "create table t (x integer)")
      (jdbc/fetch waiter "pragma busy_timeout = 1000")
      (jdbc/execute! holder "begin immediate")
      (let [stop (atom false) rounds (atom 0)
            other (future (while (not @stop)
                            (count (mapv str (range 20000)))
                            (Thread/sleep 10)
                            (swap! rounds inc)))
            busy (try (jdbc/execute! waiter "insert into t values (1)") nil
                      (catch Exception e (ex-message e)))]
        (reset! stop true)
        @other
        (check "sqlite a locked write still times out as busy" true
               (boolean (and busy (re-find #"locked" busy))))
        (check (str "sqlite a write waiting on a lock leaves other threads running ("
                    @rounds " rounds in 1 s)")
               true (> @rounds 20)))
      (jdbc/execute! holder "rollback"))
    (.delete (java.io.File. f)))

  (println "dbspec parsing")
  (check "map spec works" '(1)
         (with-open [c (jdbc/connection {:vendor "sqlite" :name ":memory:"})]
           (jdbc/execute! c "create table t (x integer)")
           (jdbc/insert! c :t {:x 7})))

  ;; Rewriting ? to $N decides which parameter goes where, so a ? that is not
  ;; really a placeholder must neither be rewritten nor consume a number. These
  ;; run without a database, so the sqlite-only build covers them.
  (println "postgres placeholder rewriting")
  (let [rewrite (deref (resolve (symbol "db.pg" "pg-placeholders")))]
    (doseq [[label in out]
            [["no placeholders"        "select 1"                    "select 1"]
             ["bare placeholder"       "?"                           "$1"]
             ["several"                "? ? ?"                       "$1 $2 $3"]
             ["two digits"             "? ? ? ? ? ? ? ? ? ? ?"       "$1 $2 $3 $4 $5 $6 $7 $8 $9 $10 $11"]
             ["string literal"         "select '?' as a, ? as b"     "select '?' as a, $1 as b"]
             ["doubled quote escape"   "select 'it''s ?' , ?"        "select 'it''s ?' , $1"]
             ["quoted identifier"      "select \"c?\" from t where x = ?"
                                       "select \"c?\" from t where x = $1"]
             ["doubled double quote"   "select \"a\"\"?\" , ?"       "select \"a\"\"?\" , $1"]
             ["line comment"           "select ? -- is this right?\n, ?"
                                       "select $1 -- is this right?\n, $2"]
             ["block comment"          "select /* ? */ ? as c"       "select /* ? */ $1 as c"]
             ["nested block comment"   "select /* a /* ? */ ? */ ? as c"
                                       "select /* a /* ? */ ? */ $1 as c"]
             ["dollar quoted"          "select $$a?b$$ , ?"          "select $$a?b$$ , $1"]
             ["dollar quoted with tag" "select $tag$ ? $tag$, ?"     "select $tag$ ? $tag$, $1"]
             ["dollar quote after an operator" "select 1 where x = $$?$$ or y = ?"
                                              "select 1 where x = $$?$$ or y = $1"]
             ;; postgres allows $ inside an identifier after the first character,
             ;; so a$b$c is one name rather than a dollar quote opening
             ["dollar inside an identifier"    "select note from t where a$b$c = ?"
                                              "select note from t where a$b$c = $1"]
             ["dollar inside an identifier, two params" "update t set note = ? where a$b$c = ?"
                                                       "update t set note = $1 where a$b$c = $2"]
             ["escape string"          "select E'\\'?' , ?"          "select E'\\'?' , $1"]
             ;; only a standalone E introduces backslash escapes; here the e ends
             ;; an identifier, so this is a plain literal and the backslash is
             ;; literal too, which leaves the ? after it a real placeholder
             ["e ending an identifier is not an escape string" "select code'a\\' , ?"
                                                              "select code'a\\' , $1"]
             ["unterminated literal"   "select '?"                   "select '?"]
             ["unterminated comment"   "select /* ?"                 "select /* ?"]]]
      (check (str "placeholders, " label) out (rewrite in)))
    ;; Rebuilding the statement one character at a time made this quadratic: 40KB
    ;; of SQL already cost 129ms of pure string copying before the query was sent.
    ;; The bound is loose enough not to be flaky and still far under what
    ;; quadratic would need for half a megabyte.
    (let [big (str "select ? /* " (apply str (repeat 500000 "x")) " */")
          t0 (System/currentTimeMillis)
          got (rewrite big)
          ms (- (System/currentTimeMillis) t0)]
      (check "placeholders, half a megabyte of sql rewrites correctly" true
             (and (clojure.string/starts-with? got "select $1 /* ")
                  (= (count got) (inc (count big)))))
      (check (str "placeholders, half a megabyte stays linear (" ms " ms)") true (< ms 5000))))

  (when-let [pg-uri (System/getenv "JOLT_TEST_PG_URI")]
    (println "jdbc.core over postgres (" pg-uri ")")
    (with-open [conn (jdbc/connection pg-uri)]
      (jdbc/execute! conn "drop table if exists jolt_person")
      (jdbc/execute! conn "create table jolt_person (id serial primary key, name text, zip integer)")
      ;; a thread waiting on the server must not stop the collector for the
      ;; others: an allocating thread keeps its pace while a query sleeps
      (let [stop (atom false) rounds (atom 0)
            other (future (while (not @stop)
                            (count (mapv str (range 20000)))
                            (Thread/sleep 10)
                            (swap! rounds inc)))]
        (jdbc/fetch conn "select pg_sleep(1)")
        (reset! stop true)
        @other
        (check (str "pg a waiting query leaves other threads running (" @rounds " rounds in 1 s)")
               true (> @rounds 20)))
      (check "pg insert! returns a result per row" '(1)
             (jdbc/insert! conn :jolt_person {:name "ada" :zip 94546}))
      (check "pg insert! :returning gives the inserted row" {:id 2 :name "hopper" :zip 3}
             (first (jdbc/insert! conn :jolt_person {:name "hopper" :zip 3} {:returning true})))
      (jdbc/delete! conn :jolt_person ["name = ?" "hopper"])
      (check "pg fetch with ? params" [{:id 1 :name "ada" :zip 94546}]
             (jdbc/fetch conn ["select * from jolt_person where name = ?" "ada"]))
      (jdbc/insert! conn :jolt_person {:name "grace" :zip 94546})
      (jdbc/update! conn :jolt_person {:zip 94540} ["zip = ?" 94546])
      (check "pg update applied" 2
             (count (jdbc/fetch conn ["select * from jolt_person where zip = ?" 94540])))
      (jdbc/atomic conn
        (jdbc/insert! conn :jolt_person {:name "tx" :zip 1}))
      (check "pg atomic commits" 1
             (count (jdbc/fetch conn ["select * from jolt_person where name = ?" "tx"])))
      (check "pg atomic rolls back" :threw
             (try (jdbc/atomic conn
                    (jdbc/insert! conn :jolt_person {:name "boom" :zip 2})
                    (throw (ex-info "no" {})))
                  (catch Throwable _ :threw)))
      (check "pg rollback discarded" 0
             (count (jdbc/fetch conn ["select * from jolt_person where name = ?" "boom"])))
      (check "pg SQL errors catch java.sql.SQLException" :caught
             (try
               (jdbc/fetch conn "select * from jolt_missing_table")
               (catch java.sql.SQLException _ :caught)))
      (check "pg SQL errors still catch Exception" :caught
             (try
               (jdbc/fetch conn "select * from jolt_missing_table")
               (catch Exception _ :caught)))
      ;; execute! promises rows affected, and sqlite delivers it; postgres used to
      ;; return nil from all three of these
      (check "pg execute! returns rows affected" 1
             (jdbc/execute! conn ["insert into jolt_person (name, zip) values (?, ?)" "rows" 7]))
      (check "pg update! returns rows affected" 1
             (jdbc/update! conn :jolt_person {:zip 8} ["name = ?" "rows"]))
      (check "pg delete! returns rows affected" 1
             (jdbc/delete! conn :jolt_person ["name = ?" "rows"]))
      (check "pg execute! returns 0 affected for ddl" 0
             (jdbc/execute! conn "create table jolt_counts (x integer)"))
      (check "pg execute! counts a multi-row update" 2
             (do (jdbc/insert-multi! conn :jolt_counts [{:x 1} {:x 1} {:x 2}])
                 (jdbc/update! conn :jolt_counts {:x 9} ["x = ?" 1])))
      (jdbc/execute! conn "drop table jolt_counts")
      (check "pg ? inside a comment does not consume a parameter" "v"
             (:c (jdbc/fetch-one conn ["select /* ? */ ? as c" "v"])))
      (check "pg ? inside a quoted identifier is left alone" "v"
             (:c (jdbc/fetch-one conn ["select ? as \"c\" /* ? */" "v"])))
      ;; postgres accepts $ inside an identifier, and reading a$b$c as a dollar
      ;; quote swallowed the rest of the statement and dropped the placeholder
      (check "pg $ inside an identifier is not a dollar quote" "x"
             (do (jdbc/execute! conn "drop table if exists jolt_dollar")
                 (jdbc/execute! conn "create table jolt_dollar (a$b$c integer, note text)")
                 (jdbc/execute! conn ["insert into jolt_dollar (a$b$c, note) values (?, ?)" 1 "x"])
                 (let [v (:note (jdbc/fetch-one conn
                                                ["select note from jolt_dollar where a$b$c = ?" 1]))]
                   (jdbc/execute! conn "drop table jolt_dollar")
                   v)))
      (jdbc/execute! conn "drop table if exists jolt_payload")
      (jdbc/execute! conn "create table jolt_payload (id serial primary key, content bytea not null)")
      ;; bytea reads back as text, in whichever format bytea_output names, so run
      ;; the round-trip under both. hex is the default and the only one a stock
      ;; server exercises; escape is what older servers and anyone who has set it
      ;; back will send, and its decoder is the easier of the two to get wrong.
      (doseq [mode ["hex" "escape"]]
        (jdbc/execute! conn (str "set bytea_output = '" mode "'"))
        (doseq [[label payload] [["embedded NULs" (byte-array [65 0 66 0 67])]
                                 ["non-UTF-8 bytes" (byte-array [-1 -2])]
                                 ["backslashes and octal digits" (byte-array [92 92 48 48 48 92])]
                                 ["every byte value" (byte-array (mapv (fn [i] (if (> i 127) (- i 256) i))
                                                                       (range 256)))]
                                 ["empty payload" (byte-array [])]]]
          (let [id (:id (first (jdbc/insert! conn :jolt_payload {:content payload}
                                             {:returning true})))
                actual (:content
                        (jdbc/fetch-one conn
                                        ["select content from jolt_payload where id = ?" id]))]
            (check (str "pg bytea/" mode " " label " returns bytes") true (bytes? actual))
            (check (str "pg bytea/" mode " " label " round-trips") (vec payload) (vec actual)))))
      (jdbc/execute! conn "reset bytea_output")
      ;; A bytea parameter carries its own type, so it does not depend on there
      ;; being a bytea column in the statement for postgres to infer from. Without
      ;; that, `select ?` infers text and the parameter comes back as the literal
      ;; string the driver sent rather than as bytes.
      (let [payload (byte-array [65 0 -1 92 66])]
        (check "pg bytea param needs no column to infer its type from"
               (vec payload)
               (vec (:c (jdbc/fetch-one conn ["select ? as c" payload]))))
        (check "pg bytea param is bytes with nothing to infer from"
               true
               (bytes? (:c (jdbc/fetch-one conn ["select ? as c" payload]))))
        (check "pg bytea param compares against a stored value" 1
               (do (jdbc/execute! conn "delete from jolt_payload")
                   (jdbc/insert! conn :jolt_payload {:content payload})
                   (count (jdbc/fetch conn ["select id from jolt_payload where content = ?" payload]))))
        (check "pg bytea param round-trips through a cast" (vec payload)
               (vec (:c (jdbc/fetch-one conn ["select cast(? as bytea) as c" payload]))))
        ;; the per-parameter type / length / format arrays have to stay aligned
        ;; with the values array, so mix a bytea in among text parameters
        (let [r (jdbc/fetch-one conn ["select ? as a, ? as b, ? as d" "before" payload "after"])]
          (check "pg mixed text and bytea params keep their positions"
                 ["before" (vec payload) "after"]
                 [(:a r) (vec (:b r)) (:d r)]))
        (check "pg empty bytea param survives with nothing to infer from" []
               (vec (:c (jdbc/fetch-one conn ["select ? as c" (byte-array [])]))))
        (check "pg nil param is still SQL NULL" nil
               (:c (jdbc/fetch-one conn ["select ? as c" nil])))
        (check "pg text param is unaffected" "plain"
               (:c (jdbc/fetch-one conn ["select ? as c" "plain"])))
        ;; a size the old hex literal would have sent as twice as many bytes, and
        ;; enough of them to catch a binary bind that only walks part of the array
        (let [big (byte-array (mapv (fn [i] (let [v (mod (* i 7) 256)]
                                              (if (> v 127) (- v 256) v)))
                                    (range 65536)))]
          (check "pg 64KB bytea param round-trips" (vec big)
                 (vec (:c (jdbc/fetch-one conn ["select ? as c" big]))))))
      (jdbc/execute! conn "drop table jolt_payload")
      (jdbc/execute! conn "drop table jolt_person")))

  ;; The :vendor/:name dbspec when db.jdbc's IConnection extension is not the
  ;; one that answers: clojure.jdbc turns it into "//127.0.0.1/<name>" and goes
  ;; through DriverManager, which used to try to open that as a file.
  (println "java.sql.DriverManager for a :vendor/:name dbspec")
  (with-open [conn (java.sql.DriverManager/getConnection "jdbc:sqlite://127.0.0.1/:memory:")]
    (check "DriverManager sqlite url with clojure.jdbc's default host" [{:one 1}]
           (jdbc/fetch conn "select 1 as one")))
  (with-open [conn (java.sql.DriverManager/getConnection "jdbc:sqlite://localhost:5432/:memory:")]
    (check "DriverManager sqlite url with host and port" [{:one 1}]
           (jdbc/fetch conn "select 1 as one")))

  (next-jdbc-test/run check)
  (registry-test/run check)
  (pool-test/run check)

  ;; The suite leaves futures behind, and a returning -main waits the full 60 s
  ;; agent keep-alive for their pool. Everything has been dereferenced by here.
  (try
    (if (pos? @failures)
      (throw (ex-info "test failures" {:n @failures}))
      (println "all checks passed"))
    (finally (shutdown-agents))))
