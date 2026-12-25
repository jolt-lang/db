(ns pool-test
  "Connection pooling: the generic db.pool over a fake Connector, and pooled
  datasources over sqlite through next.jdbc and jdbc.core. Called from
  jdbc.core-test/-main; shares its check plumbing."
  (:require [clojure.string :as str]
            [db.pool :as pool]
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
  "A Connector whose resources are numbered maps; `log` records every call.
  :connect-delay makes each connect take that long, to widen a race."
  [log & {:keys [valid? reset fail-connect connect-delay]}]
  (let [n (atom 0)]
    (reify pool/Connector
      (connect [_]
        (when (and fail-connect (fail-connect)) (throw (ex-info "connect refused" {})))
        (when connect-delay (Thread/sleep connect-delay))
        (let [r {:id (swap! n inc)}] (swap! log conj [:connect (:id r)]) r))
      (valid? [_ r] (if valid? (valid? r) true))
      (reset [_ r] (swap! log conj [:reset (:id r)]) (if reset (reset r) true))
      (destroy [_ r] (swap! log conj [:destroy (:id r)]) nil))))

(defn- count-of [log k] (count (filter #(= k (first %)) @log)))

(defn- rejects
  "The message fixed-pool throws for opts, or nil when it accepts them."
  [opts]
  (try (pool/fixed-pool (fake-connector (atom [])) opts) nil
       (catch IllegalArgumentException e (ex-message e))))

(defn- within
  "Poll ok? every 2 ms for up to ms; answers what it last answered, so pass a
  predicate that is nil or false until the housekeeper has done its work (a
  count is truthy at zero). For a state the housekeeper reaches on its own
  schedule."
  [ms ok?]
  (let [end (+ (System/nanoTime) (* 1000000 ms))]
    (loop []
      (let [v (ok?)]
        (if (or v (>= (System/nanoTime) end))
          v
          (do (Thread/sleep 2) (recur)))))))

(defn- ids-of
  "The resource ids the log records under event, in order."
  [log event]
  (mapv second (filter #(= event (first %)) @log)))

(defn- option-checks [check]
  (println "pool options")
  (doseq [[label opts mentions]
          [["an option renamed before 0.7.0 is named" {:max-size 2} ":maximum-pool-size"]
           ["a timeout renamed before 0.7.0 is named" {:acquire-timeout-ms 5} ":connection-timeout"]
           ["an idle limit renamed before 0.7.0 is named" {:max-idle-ms 5} ":idle-timeout"]
           ["a lifetime renamed before 0.7.0 is named" {:max-lifetime-ms 5} ":max-lifetime"]
           ["an unknown option is refused" {:nonsense 1} "unknown pool option :nonsense"]
           ["a zero pool size is refused" {:maximum-pool-size 0} ":maximum-pool-size"]
           ["a negative idle minimum is refused" {:minimum-idle -1} ":minimum-idle"]
           ["an idle minimum above the pool size is refused"
            {:minimum-idle 3 :maximum-pool-size 2} ":minimum-idle"]
           ["a validation timeout that outlasts the connection timeout is refused"
            {:connection-timeout 1000 :validation-timeout 5000} ":validation-timeout"]
           ["a negative connection timeout is refused" {:connection-timeout -1} ":connection-timeout"]
           ["a leak threshold under two seconds is refused"
            {:leak-detection-threshold 1999} ":leak-detection-threshold"]
           ["a keepalive that outlasts the lifetime is refused"
            {:keepalive-time 100 :max-lifetime 100} ":keepalive-time"]
           ["a zero housekeeping period is refused" {:housekeeping-period-ms 0} ":housekeeping-period-ms"]
           ["a non-boolean suspension flag is refused" {:allow-pool-suspension :yes}
            ":allow-pool-suspension"]
           ["a non-string pool name is refused" {:pool-name :main} ":pool-name"]]]
    (check label true (boolean (some-> (rejects opts) (str/includes? mentions)))))
  (check "a two second leak threshold is accepted" nil (rejects {:leak-detection-threshold 2000}))
  (check "no limit is written as zero or nil" nil
         (rejects {:idle-timeout 0 :max-lifetime nil}))
  (check "an idle minimum up to the pool size is accepted" nil
         (rejects {:minimum-idle 2 :maximum-pool-size 2}))
  (check "a validation timeout of zero waits for the check" nil (rejects {:validation-timeout 0})))

(defn- unnamed-pool-name
  "What fixed-pool calls itself when not told."
  []
  (pool/pool-name (pool/fixed-pool (fake-connector (atom [])))))

(defn- generic-checks [check]
  (println "db.pool over a fake connector")
  (let [log (atom [])
        p (pool/fixed-pool (fake-connector log) {:pool-name "main" :maximum-pool-size 2})]
    (check "the pool takes its name" "main" (pool/pool-name p))
    (check "a fresh pool is open" false (pool/closed? p))
    (dotimes [_ 5] (pool/release p (pool/acquire p)))
    (check "a released resource is reused" 1 (count-of log :connect))
    (check "each release resets the resource" 5 (count-of log :reset))
    (let [a (pool/acquire p) b (pool/acquire p)]
      (check "maximum-pool-size resources are handed out at once" 2 (count-of log :connect))
      (check "stats while both are out"
             {:pool-name "main" :maximum-pool-size 2 :minimum-idle 0
              :open 2 :idle 0 :in-use 2 :validating 0 :waiting 0 :suspended false :closed false}
             (pool/stats p))
      (let [t0 (System/nanoTime)]
        (check "acquire past maximum-pool-size times out" :timeout
               (threw #(pool/acquire p 50)))
        (check "the timeout is honoured" true
               (< 40 (quot (- (System/nanoTime) t0) 1000000) 1000)))
      (let [waiter (future (pool/acquire p 2000))]
        (Thread/sleep 30)
        (check "a blocked borrower is counted as waiting" 1 (:waiting (pool/stats p)))
        (pool/release p a)
        (check "a release hands the resource to a waiting acquire" a (deref waiter 2000 :hung))
        (pool/release p @waiter))
      (pool/release p b))
    (check "stats once everything is back"
           {:pool-name "main" :maximum-pool-size 2 :minimum-idle 0
            :open 2 :idle 2 :in-use 0 :validating 0 :waiting 0 :suspended false :closed false}
           (pool/stats p))
    (pool/close! p)
    (check "close! destroys the idle resources" 2 (count-of log :destroy))
    (check "a closed pool says so" true (pool/closed? p))
    (check "acquire after close! throws" :closed (threw #(pool/acquire p))))

  (let [names (repeatedly 2 unnamed-pool-name)]
    (check "an unnamed pool is given a name" true (every? #(re-matches #"db-pool-\d+" %) names))
    (check "and no two of them share it" 2 (count (set names))))

  (let [log (atom [])
        p (pool/fixed-pool (fake-connector log :reset (constantly false)) {:maximum-pool-size 1})]
    (pool/release p (pool/acquire p))
    (pool/release p (pool/acquire p))
    (check "a resource reset refuses is destroyed, not reused" [2 2]
           [(count-of log :connect) (count-of log :destroy)]))

  (let [log (atom [])
        p (pool/fixed-pool (fake-connector log :reset (fn [_] (throw (ex-info "boom" {}))))
                           {:pool-name "boom" :maximum-pool-size 1})]
    (pool/release p (pool/acquire p))
    (check "a reset that throws destroys the resource and frees its slot"
           {:pool-name "boom" :maximum-pool-size 1 :minimum-idle 0
            :open 0 :idle 0 :in-use 0 :validating 0 :waiting 0 :suspended false :closed false}
           (pool/stats p)))

  (let [log (atom [])
        p (pool/fixed-pool (fake-connector log :valid? #(not= 1 (:id %)))
                           {:maximum-pool-size 1 :validate-after-ms 0})]
    (pool/release p (pool/acquire p))
    (check "an idle resource that fails valid? is replaced" 2 (:id (pool/acquire p)))
    (check "and destroyed" 1 (count-of log :destroy)))

  (let [log (atom [])
        p (pool/fixed-pool (fake-connector log) {:maximum-pool-size 1 :max-lifetime 20})]
    (pool/release p (pool/acquire p))
    (Thread/sleep 40)
    (check "a resource past max-lifetime is replaced on acquire" 2 (:id (pool/acquire p))))

  (let [log (atom [])
        p (pool/fixed-pool (fake-connector log) {:maximum-pool-size 1 :idle-timeout 20})]
    (pool/release p (pool/acquire p))
    (Thread/sleep 40)
    (check "a resource idle past idle-timeout is replaced on acquire" 2 (:id (pool/acquire p))))

  (let [log (atom [])
        fail (atom true)
        p (pool/fixed-pool (fake-connector log :fail-connect #(deref fail)) {:maximum-pool-size 1})]
    (check "a failed connect throws" :threw (threw #(pool/acquire p 50)))
    (reset! fail false)
    (check "a failed connect does not leak the slot" 1 (:id (pool/acquire p 50))))

  (let [log (atom [])
        p (pool/fixed-pool (fake-connector log) {:maximum-pool-size 1})
        r (pool/acquire p)]
    (pool/close! p)
    (pool/release p r)
    (check "a resource returned after close! is destroyed" 1 (count-of log :destroy)))

  (let [log (atom [])
        p (pool/fixed-pool (fake-connector log) {:maximum-pool-size 3})
        done (doall (for [_ (range 6)]
                      (future (dotimes [_ 30]
                                (let [r (pool/acquire p 5000)]
                                  (Thread/sleep 1)
                                  (pool/release p r)))
                              :ok)))]
    (check "concurrent borrowers all finish" (repeat 6 :ok) (map #(deref % 10000 :hung) done))
    (check "and never open more than maximum-pool-size" true (<= (count-of log :connect) 3))
    (check "every resource came back" 0 (:in-use (pool/stats p)))
    (pool/close! p)))

(defn- housekeeper-checks [check]
  (println "the housekeeper")
  (let [log (atom [])
        p (pool/fixed-pool (fake-connector log)
                           {:pool-name "top" :maximum-pool-size 3 :minimum-idle 2
                            :housekeeping-period-ms 5})]
    (check ":minimum-idle resources are opened without an acquire" 2
           (within 1000 #(when (<= 2 (count-of log :connect)) (count-of log :connect))))
    (check "and sit idle in the pool" 2 (within 1000 #(when (= 2 (:idle (pool/stats p))) 2)))
    (check "which takes a housekeeper thread" true (:housekeeping (pool/metrics p)))
    (pool/close! p)
    (check "and close! stops it" false (:housekeeping (pool/metrics p))))

  (let [log (atom [])
        refuse (atom false)
        p (pool/fixed-pool (fake-connector log :reset (fn [_] (not @refuse)))
                           {:pool-name "refill" :maximum-pool-size 2 :minimum-idle 2
                            :housekeeping-period-ms 5})]
    (within 1000 #(= 2 (:idle (pool/stats p))))
    (let [[a b] (vec (doall (repeatedly 2 #(pool/acquire p 1000))))]
      (reset! refuse true)
      (pool/release p a)
      (reset! refuse false)
      (pool/release p b)
      (check "a resource lost is replaced to hold :minimum-idle" 3
             (within 1000 #(when (<= 3 (count-of log :connect)) (count-of log :connect))))
      (check "and the pool is full again" 2 (within 1000 #(when (= 2 (:idle (pool/stats p))) 2))))
    (pool/close! p))

  (let [log (atom [])
        p (pool/fixed-pool (fake-connector log)
                           {:pool-name "evict" :maximum-pool-size 4 :minimum-idle 1
                            :idle-timeout 20 :housekeeping-period-ms 5})]
    (let [rs (doall (repeatedly 3 #(pool/acquire p 1000)))]
      (doseq [r rs] (pool/release p r)))
    ;; however many there are: the housekeeper's own top-up can have added one
    ;; as the first was being opened
    (check "resources idle past :idle-timeout are retired without a borrower, down to :minimum-idle"
           true
           (boolean (within 1500 #(when (and (= 1 (:idle (pool/stats p)))
                                             (= (dec (count-of log :connect)) (count-of log :destroy)))
                                       true))))
    (pool/close! p))

  (let [log (atom [])
        p (pool/fixed-pool (fake-connector log)
                           {:pool-name "shrink" :maximum-pool-size 3
                            :idle-timeout 20 :housekeeping-period-ms 5})]
    (let [rs (doall (repeatedly 3 #(pool/acquire p 1000)))]
      (doseq [r rs] (pool/release p r)))
    (check "with no :minimum-idle the pool empties itself"
           [3 {:open 0 :idle 0 :in-use 0 :validating 0}]
           (within 1500 #(when (= 3 (count-of log :destroy))
                           [(count-of log :destroy)
                            (select-keys (pool/stats p) [:open :idle :in-use :validating])])))
    (check "and the housekeeper lets go of an empty pool" true
           (within 1500 #(not (:housekeeping (pool/metrics p)))))
    (check "lending again wakes a new one" true
           (do (pool/release p (pool/acquire p 1000))
               (within 1500 #(:housekeeping (pool/metrics p)))))
    (pool/close! p))

  ;; Returning a resource takes it out of the pool for a moment, while it is
  ;; reset. A housekeeper that looked at the pool in that moment found it
  ;; empty and let go of it, and nothing started another.
  (let [kept (atom 0)]
    (dotimes [_ 30]
      (let [p (pool/fixed-pool (fake-connector (atom []))
                               {:pool-name "hand-back" :maximum-pool-size 1 :idle-timeout 60000})]
        (pool/release p (pool/acquire p 1000))
        (when (:housekeeping (pool/metrics p)) (swap! kept inc))
        (pool/close! p)))
    (check "a pool with an idle resource always has a housekeeper" 30 @kept))

  (let [log (atom [])
        p (pool/fixed-pool (fake-connector log)
                           {:pool-name "mortal" :maximum-pool-size 2 :minimum-idle 1
                            :max-lifetime 40 :housekeeping-period-ms 5})]
    (within 1000 #(= 1 (:idle (pool/stats p))))
    (check "a resource past :max-lifetime is replaced without a borrower" true
           (boolean (within 1500 #(when (<= 2 (count-of log :connect)) true))))
    (check "the expired one is closed" true (within 1500 #(when (pos? (count-of log :destroy)) true)))
    (check "and the pool still holds :minimum-idle" 1 (within 1000 #(when (= 1 (:idle (pool/stats p))) 1)))
    (pool/close! p))

  (let [log (atom [])
        dead (atom false)
        p (pool/fixed-pool (fake-connector log :valid? (fn [_] (not @dead)))
                           {:pool-name "keepalive" :maximum-pool-size 1 :minimum-idle 1
                            :validate-after-ms 0 :keepalive-time 20 :housekeeping-period-ms 5})]
    (within 1000 #(= 1 (:idle (pool/stats p))))
    (check "a live idle resource is left alone" 0 (count-of log :destroy))
    (reset! dead true)
    (check "one that fails its keepalive is replaced before a borrower asks" true
           (boolean (within 1500 #(when (<= 2 (count-of log :connect)) true))))
    (reset! dead false)
    (check "and it counts as a validation failure" true
           (pos? (:validation-failures (pool/metrics p))))
    (check "with no error for the housekeeper" 0 (:housekeeper-errors (pool/metrics p)))
    (pool/close! p))

  (let [log (atom [])
        down (atom true)
        p (pool/fixed-pool (fake-connector log :fail-connect #(deref down))
                           {:pool-name "outage" :maximum-pool-size 1 :minimum-idle 1
                            :housekeeping-period-ms 5})]
    (Thread/sleep 60)
    (check "a database refusing connections is no error for the housekeeper"
           [true true 0]
           [(:housekeeping (pool/metrics p))
            (pos? (:connect-failed (pool/metrics p)))
            (:housekeeper-errors (pool/metrics p))])
    (reset! down false)
    (check "and it keeps trying until the database answers" 1
           (within 1500 #(when (= 1 (:idle (pool/stats p))) 1)))
    (pool/close! p))

  (let [log (atom [])
        p (pool/fixed-pool (fake-connector log)
                           {:pool-name "quiet" :idle-timeout 0 :max-lifetime 0})]
    (pool/release p (pool/acquire p))
    (check "a pool with nothing to retire or report runs no housekeeper" false
           (:housekeeping (pool/metrics p)))
    (check "and still lends" 1 (:id (pool/acquire p 1000)))
    (pool/close! p))

  ;; The stretch is only observable once a lifetime has passed, which is too
  ;; long to wait for, so it is read off the entry a lifetime is written into.
  (let [stretch (fn [max-lifetime]
                  (let [t 1000
                        e (#'pool/entry-for {:max-lifetime max-lifetime} :r t)]
                    (- (:expires-at e) (:born e))))
        exact (vec (repeatedly 20 #(stretch 10000)))
        long (vec (repeatedly 40 #(stretch 60000)))]
    (check "a lifetime of ten seconds or less is kept exactly" (vec (repeat 20 10000)) exact)
    (check "a longer one is never shortened, nor stretched past 2.5%" true
           (every? (fn [d] (and (<= 60000 d) (< d 61500))) long))
    (check "and some of them are stretched" true (boolean (some #(> % 60000) long))))

  ;; Under light traffic the same resource is lent again and again and the
  ;; others age out, instead of all taking turns and none ever standing idle
  ;; long enough to be retired.
  (let [log (atom [])
        p (pool/fixed-pool (fake-connector log)
                           {:pool-name "hot" :maximum-pool-size 3
                            :idle-timeout 30 :housekeeping-period-ms 5})]
    (let [rs (doall (repeatedly 3 #(pool/acquire p 1000)))]
      ;; returned 2 ms apart, so the last is unambiguously the most recent
      (doseq [r rs]
        (pool/release p r)
        (Thread/sleep 2))
      (let [lent (vec (for [_ (range 12)]
                        (let [r (pool/acquire p 1000)]
                          (pool/release p r)
                          (Thread/sleep 3)
                          (:id r))))]
        (check "the resource returned last is the one lent again" 1 (count (set lent)))
        (within 1500 #(when (<= 2 (count-of log :destroy)) true))
        (check "while the others age out, not it" true
               (not (some #{(first lent)} (take 2 (ids-of log :destroy)))))))
    (pool/close! p))

  ;; The race the queue core exists for: the housekeeper and the borrowers each
  ;; hold a slot while they connect, so neither can overshoot the other.
  (let [log (atom [])
        p (pool/fixed-pool (fake-connector log :connect-delay 15)
                           {:pool-name "race" :maximum-pool-size 2 :minimum-idle 2
                            :housekeeping-period-ms 5})
        done (doall (for [_ (range 8)]
                      (future (dotimes [_ 10]
                                (let [r (pool/acquire p 2000)]
                                  (Thread/sleep 1)
                                  (pool/release p r)))
                              :ok)))]
    (check "borrowers racing a slow top-up all finish" (vec (repeat 8 :ok))
           (vec (map #(deref % 10000 :hung) done)))
    (check "and the pool never grows past :maximum-pool-size" true
           (<= (count-of log :connect) 2))
    (check "with nothing stuck" {:in-use 0 :validating 0}
           (select-keys (pool/stats p) [:in-use :validating]))
    (pool/close! p)))

(defn- validation-checks [check]
  (println "validation timeouts")
  ;; resource 1 passes its check, but only after 300 ms
  (let [log (atom [])
        p (pool/fixed-pool (fake-connector log :valid? (fn [r] (when (= 1 (:id r)) (Thread/sleep 300)) true))
                           {:pool-name "slow-check" :maximum-pool-size 2 :validate-after-ms 0
                            :validation-timeout 50})
        r1 (pool/acquire p 1000)]
    (pool/release p r1)
    (let [t0 (System/nanoTime)
          r2 (pool/acquire p 2000)
          ms (quot (- (System/nanoTime) t0) 1000000)]
      (check "a check slower than :validation-timeout does not stall the borrower" 2 (:id r2))
      (check "a fresh resource is lent well before the check ends" true (< ms 250))
      (check "the slow one stays open, still being checked"
             {:open 2 :idle 0 :in-use 1 :validating 1}
             (select-keys (pool/stats p) [:open :idle :in-use :validating]))
      (check "the timeout is counted" 1 (:validation-timeouts (pool/metrics p)))
      (check "and the handle is not closed under the check" 0 (count-of log :destroy))
      (pool/release p r2))
    (check "it is destroyed once the check returns" 1 (within 1000 #(when (= 1 (count-of log :destroy)) 1)))
    (check "and its slot given back" {:open 1 :idle 1 :validating 0}
           (within 1000 #(let [s (select-keys (pool/stats p) [:open :idle :validating])]
                           (when (= {:open 1 :idle 1 :validating 0} s) s))))
    (check "with no error for the housekeeper" 0 (:housekeeper-errors (pool/metrics p)))
    (pool/close! p))

  (let [log (atom [])
        p (pool/fixed-pool (fake-connector log :valid? (fn [r] (when (= 1 (:id r)) (Thread/sleep 400)) true))
                           {:pool-name "stuck" :maximum-pool-size 2 :validate-after-ms 0
                            :validation-timeout 50})
        r1 (pool/acquire p 1000)]
    (pool/release p r1)
    (let [r2 (pool/acquire p 2000)]
      (check "a stuck check holds its slot" :timeout (threw #(pool/acquire p 100)))
      (check "so the pool stays within :maximum-pool-size" 2 (:open (pool/stats p)))
      (check "with the other resource lent" 1 (:in-use (pool/stats p)))
      (pool/release p r2))
    (check "until the check returns and frees it" {:open 1 :idle 1 :validating 0}
           (within 1000 #(let [s (select-keys (pool/stats p) [:open :idle :validating])]
                           (when (= {:open 1 :idle 1 :validating 0} s) s))))
    (pool/close! p))

  (let [log (atom [])
        p (pool/fixed-pool (fake-connector log :valid? (fn [_] (Thread/sleep 150) true))
                           {:pool-name "patient" :maximum-pool-size 1 :validate-after-ms 0
                            :validation-timeout 0})
        r1 (pool/acquire p 1000)]
    (pool/release p r1)
    (let [t0 (System/nanoTime)
          again (pool/acquire p 2000)
          ms (quot (- (System/nanoTime) t0) 1000000)]
      (check "with no :validation-timeout the check is waited for" 1 (:id again))
      (check "however long it takes" true (<= 140 ms 400))
      (check "and a resource that passes is kept" 0 (count-of log :destroy)))
    (pool/close! p))

  (let [log (atom [])
        p (pool/fixed-pool (fake-connector log :valid? (fn [_] (throw (ex-info "gone" {}))))
                           {:pool-name "throws" :maximum-pool-size 1 :validate-after-ms 0})]
    (pool/release p (pool/acquire p 1000))
    (check "a check that throws counts as dead" 2 (:id (pool/acquire p 1000)))
    (check "and as a validation failure" 1 (:validation-failures (pool/metrics p)))
    (pool/close! p)))

(defn- upkeep-checks [check]
  (println "upkeep under odd timings")
  (check "a short :connection-timeout alone is accepted" nil (rejects {:connection-timeout 1000}))
  (check "and so is one of zero" nil (rejects {:connection-timeout 0}))

  (let [log (atom [])
        p (pool/fixed-pool (fake-connector log :valid? (fn [_] (Thread/sleep 5) true))
                           {:maximum-pool-size 1 :minimum-idle 1 :validation-timeout 0
                            :keepalive-time 10 :housekeeping-period-ms 5})]
    (Thread/sleep 150)
    (check "a keepalive with no :validation-timeout keeps a live resource" [1 0]
           [(count-of log :connect) (count-of log :destroy)])
    (pool/close! p))

  (let [log (atom [])
        p (pool/fixed-pool (fake-connector log)
                           {:maximum-pool-size 1 :idle-timeout 80 :keepalive-time 10
                            :housekeeping-period-ms 5})]
    (pool/release p (pool/acquire p 1000))
    (check "keepalive checks do not put off :idle-timeout" true
           (boolean (within 1500 #(pos? (count-of log :destroy)))))
    (pool/close! p))

  (let [log (atom [])
        running (atom 0)
        most (atom 0)
        p (pool/fixed-pool (fake-connector log :valid? (fn [_]
                                                         (swap! most max (swap! running inc))
                                                         (Thread/sleep 150)
                                                         (swap! running dec)
                                                         true))
                           {:maximum-pool-size 3 :keepalive-time 40 :housekeeping-period-ms 5})
        rs (doall (repeatedly 3 #(pool/acquire p 1000)))]
    (doseq [r rs] (pool/release p r))
    (Thread/sleep 50)
    (within 1000 #(pos? @running))
    (Thread/sleep 20)
    (check "resources in a keepalive check are still counted" 3 (:open (pool/stats p)))
    (check "and shown as being checked" true (pos? (:validating (pool/stats p))))
    (within 1000 #(<= 2 @most))
    (check "keepalive checks run side by side" true (<= 2 @most))
    (pool/close! p))

  (let [p (pool/fixed-pool (fake-connector (atom []))
                           {:maximum-pool-size 3 :minimum-idle 1 :housekeeping-period-ms 5})
        _ (within 1000 #(= 1 (:idle (pool/stats p))))
        r (pool/acquire p 1000)]
    (check ":minimum-idle are kept ready beside the borrowed ones" {:idle 1 :in-use 1}
           (do (within 1000 #(= 1 (:idle (pool/stats p))))
               (select-keys (pool/stats p) [:idle :in-use])))
    (pool/release p r)
    (pool/close! p))

  ;; two of four are past their lifetime; the other two are :minimum-idle
  (let [log (atom [])
        p (pool/fixed-pool (fake-connector log) {:maximum-pool-size 4 :idle-timeout 0 :max-lifetime 0})
        rs (doall (repeatedly 4 #(pool/acquire p 1000)))
        offers (:offers p)]
    (doseq [r rs] (pool/release p r))
    (doseq [e (#'pool/idle-entries p)]
      (.remove offers e)
      (.offer offers (cond-> (assoc e :returned 0) (<= (:id (:res e)) 2) (assoc :expires-at 0))))
    (#'pool/evict-idle! (update p :opts assoc :minimum-idle 2 :idle-timeout 1))
    (check "retiring the expired leaves :minimum-idle of the rest" [1 2] (ids-of log :destroy))
    (pool/close! p))

  (let [reports (atom [])
        p (pool/fixed-pool (fake-connector (atom []))
                           {:maximum-pool-size 1 :leak-detection-threshold 2000
                            :allow-pool-suspension true :on-leak #(swap! reports conj %)})
        r (pool/acquire p 1000)]
    (pool/suspend! p)
    (swap! (:state p) update :in-use (fn [v] (mapv #(update % :leak-due - 60000) v)))
    (check "a leak due during a suspension does not keep the housekeeper spinning" true
           (< 1000 (#'pool/wake-after p)))
    (dotimes [_ 3] (#'pool/report-leaks! p))
    (check "an overdue leak is reported once, not once per threshold missed" 1 (count @reports))
    (pool/release p r)
    (pool/close! p))

  ;; an Error is no Exception, and must not cost the pool a slot either
  (let [boom (fn [_] (throw (AssertionError. "boom")))]
    (let [p (pool/fixed-pool (fake-connector (atom []) :reset boom) {:maximum-pool-size 1})]
      (threw #(try (pool/release p (pool/acquire p 1000)) (catch Throwable _ nil)))
      (check "an Error from reset frees the slot" {:id 2}
             (try (pool/acquire p 50) (catch Throwable e (ex-message e))))
      (pool/close! p))
    (doseq [vt [0 50]]
      (let [p (pool/fixed-pool (fake-connector (atom []) :valid? boom)
                               {:maximum-pool-size 1 :validate-after-ms 0 :validation-timeout vt})]
        (pool/release p (pool/acquire p 1000))
        (check (str "an Error from valid? counts as dead, :validation-timeout " vt) {:id 2}
               (try (pool/acquire p 300) (catch Throwable e (ex-message e))))
        (pool/close! p))))

  (let [log (atom [])
        p (pool/fixed-pool (fake-connector log) {:maximum-pool-size 1})
        now (#'pool/now-ms)]
    (pool/close! p)
    (check "a borrower overtaken by close! opens nothing" [:closed 0]
           [(threw #(#'pool/borrow p now (+ now 300) nil)) (count-of log :connect)]))

  (let [p (pool/fixed-pool (fake-connector (atom [])) {:maximum-pool-size 1})
        r (pool/acquire p 1000)
        now (#'pool/now-ms)]
    (pool/close! p)
    (check "and does not sit out its timeout" [:closed true]
           [(threw #(#'pool/borrow p now (+ now 1000) nil)) (< (- (#'pool/now-ms) now) 500)])
    (pool/release p r))

  (let [d (ds/pooled-datasource "sqlite::memory:"
                                {:pool-fn nil :init nil :connection-init-sql nil
                                 :connection-test-query nil :transaction-isolation nil})]
    (check "a datasource option of nil is as good as absent" [{:one 1}]
           (nj/execute! d ["select 1 as one"]))
    (ds/close-datasource d))

  (let [made (atom nil)
        d (ds/pooled-datasource "sqlite::memory:"
                                {:pool-fn (fn [c opts] (reset! made opts) (pool/fixed-pool c)) :shards 2})]
    (check "a :pool-fn is handed options of its own" 2 (:shards @made))
    (ds/close-datasource d)))

(defn- leak-site
  "Borrow from p on the calling thread, for a leak report to point at."
  [p]
  (pool/acquire p 1000))

(defn- leak-checks [check]
  (println "leak detection")
  ;; The threshold is two seconds at least, so four pools run side by side
  ;; while one of them sits out two thresholds.
  (let [reports (atom [])
        on-leak (fn [r] (swap! reports conj r))
        sink (java.io.StringWriter.)
        stderr (deref #'*err*)
        leaky (pool/fixed-pool (fake-connector (atom []))
                               {:pool-name "leaky" :maximum-pool-size 1
                                :leak-detection-threshold 2000 :on-leak on-leak})
        prompt (pool/fixed-pool (fake-connector (atom []))
                                {:pool-name "prompt" :maximum-pool-size 1
                                 :leak-detection-threshold 2000 :on-leak on-leak})
        ;; no :on-leak: the default sink is *err*
        unsung (pool/fixed-pool (fake-connector (atom []))
                                {:pool-name "unsung" :maximum-pool-size 1
                                 :leak-detection-threshold 2000})
        touchy (pool/fixed-pool (fake-connector (atom []))
                                {:pool-name "touchy" :maximum-pool-size 1
                                 :leak-detection-threshold 2000
                                 :on-leak (fn [_] (throw (ex-info "the log is down" {})))})
        held (deref (future (do (.setName (Thread/currentThread) "leaky") (leak-site leaky)))
                    2000 :hung)]
    ;; read at once: a housekeeper started before the resource is recorded
    ;; could look at an empty pool and let go of it
    (check "a resource out on loan has a housekeeper" true (:housekeeping (pool/metrics leaky)))
    (try
      (alter-var-root #'*err* (constantly sink))
      (let [unsung-r (pool/acquire unsung 1000)
            touchy-r (pool/acquire touchy 1000)
            _ (dotimes [_ 20]
                (pool/release prompt (pool/acquire prompt 1000))
                (Thread/sleep 5))
            _ (within 6000 #(when (<= 2 (count (filter #(= :leak (:event %)) @reports))) true))
            leaks (vec (filter #(= :leak (:event %)) @reports))
            report-1 (nth leaks 0 nil)
            report-2 (nth leaks 1 nil)
            _ (pool/release leaky held)
            _ (within 1000 #(when (some #(= :leak-returned (:event %)) @reports) true))
            returned (first (filter #(= :leak-returned (:event %)) @reports))
            _ (pool/release unsung unsung-r)
            _ (pool/release touchy touchy-r)
            out (str sink)]
        (check "a resource held past the threshold is reported" 2 (count leaks))
        (check "with its pool's name" "leaky" (:pool-name report-1))
        (check "and how long it has been held" true (<= 2000 (:held-ms report-1) 2600))
        (check "by the thread that borrowed it" "leaky" (get-in report-1 [:thread :name]))
        (check "from the call that borrowed it" true
               (boolean (some #(= 'pool-test/leak-site (:fn %)) (:frames report-1))))
        (check "and again a threshold later" true (<= 4000 (:held-ms report-2) 4700))
        (check "each report numbered" [1 2] (mapv :report leaks))
        (check "and once more when it comes back" [:leak-returned 2] ((juxt :event :report) returned))
        (check "the reports are counted" 2 (:leaks (pool/metrics leaky)))
        (check "and the resource is none the worse" 1 (:id (pool/acquire leaky 1000)))
        (check "a resource returned before the threshold is not reported" []
               (vec (filter #(= "prompt" (:pool-name %)) @reports)))
        (check "with no :on-leak the report goes to *err*" true
               (and (str/includes? out "unsung") (str/includes? out "held for")))
        (check "an :on-leak that throws costs the pool nothing" [true true 0]
               [(= 1 (:id (pool/acquire touchy 1000)))
                (pos? (:leaks (pool/metrics touchy)))
                (:housekeeper-errors (pool/metrics touchy))]))
      (finally (alter-var-root #'*err* (constantly stderr))))
    (doseq [p [leaky prompt unsung touchy]]
      (pool/close! p))))

(defn- suspension-checks [check]
  (println "suspension")
  (let [log (atom [])
        p (pool/fixed-pool (fake-connector log) {:pool-name "closed-shop" :maximum-pool-size 1})]
    (pool/release p (pool/acquire p 1000))
    (check "a pool does not suspend unless it allows it" :suspension (threw #(pool/suspend! p)))
    (check "and goes on lending" false (pool/suspended? p))
    (check "with the resource it already had" 1 (:id (pool/acquire p 1000)))
    (pool/close! p))

  (let [p (pool/fixed-pool (fake-connector (atom []))
                           {:pool-name "siesta" :maximum-pool-size 1 :allow-pool-suspension true})
        r (pool/acquire p 1000)]
    (check "suspend! answers whether the pool is suspended" true (pool/suspend! p))
    (pool/release p r)
    (check "a suspended pool lends nothing, not even what is idle" :timeout (threw #(pool/acquire p 50)))
    (check "and says so in the error" true
           (boolean (some-> (try (pool/acquire p 50) nil (catch Exception e (ex-message e)))
                            (str/includes? "suspended"))))
    (check "the idle resource is kept for when it resumes" {:idle 1 :suspended true}
           (select-keys (pool/stats p) [:idle :suspended]))
    (check "suspend! again changes nothing" true (pool/suspend! p))
    (check "resume! answers whether it is still suspended" false (pool/resume! p))
    (check "and lending resumes with what was idle" 1 (:id (pool/acquire p 1000)))
    (check "resume! on a running pool changes nothing" false (pool/resume! p))
    (pool/close! p))

  (let [p (pool/fixed-pool (fake-connector (atom []))
                           {:pool-name "revive" :maximum-pool-size 1 :allow-pool-suspension true})
        r (pool/acquire p 1000)]
    (pool/suspend! p)
    (let [waiter (future (pool/acquire p 5000))]
      (Thread/sleep 30)
      (check "a borrower arriving during a suspension waits" :waiting (deref waiter 20 :waiting))
      (pool/release p r)
      (check "rather than taking what comes back" :waiting (deref waiter 50 :waiting))
      (pool/resume! p)
      (check "and is lent to as soon as it resumes" {:id 1} (deref waiter 2000 :hung)))
    (pool/close! p))

  (let [p (pool/fixed-pool (fake-connector (atom []))
                           {:pool-name "last-call" :maximum-pool-size 1 :allow-pool-suspension true})]
    (pool/suspend! p)
    (let [waiter (future (threw #(pool/acquire p 30000)))]
      (Thread/sleep 30)
      (pool/close! p)
      (check "closing a suspended pool wakes those waiting for it" :closed (deref waiter 2000 :hung)))
    (check "and leaves it not suspended" false (pool/suspended? p)))

  (let [log (atom [])
        p (pool/fixed-pool (fake-connector log)
                           {:pool-name "paused" :maximum-pool-size 1 :idle-timeout 20
                            :housekeeping-period-ms 5 :allow-pool-suspension true})]
    (pool/release p (pool/acquire p 1000))
    (pool/suspend! p)
    (Thread/sleep 120)
    (check "the housekeeper rests while the pool is suspended" 0 (count-of log :destroy))
    (pool/resume! p)
    (check "and retires what sat idle once it resumes" true
           (boolean (within 1000 #(when (pos? (count-of log :destroy)) true))))
    (pool/close! p)))

;; A Pool as written before 0.7.0: the five methods there were, no more.
(defrecord LegacyPool []
  pool/Pool
  (acquire [_] :legacy)
  (acquire [_ _] :legacy)
  (release [_ _] nil)
  (close! [_] nil)
  (stats [_] {:open 1}))

(defn- metrics-checks [check]
  (println "metrics")
  (let [events (atom [])
        p (pool/fixed-pool (fake-connector (atom []) :reset (constantly false))
                           {:pool-name "counted" :maximum-pool-size 1
                            :metrics-tracker (fn [event info] (swap! events conj [event info]))})
        r (pool/acquire p 1000)]
    (pool/release p r)
    (let [r2 (pool/acquire p 1000)]
      (threw #(pool/acquire p 50))
      (pool/close! p)
      (pool/release p r2))
    (check "the tracker hears of every resource that comes and goes"
           [:created :acquired :released :retired :created :acquired :timeouts :released :retired]
           (mapv first @events))
    (check "with why it went" [:reset-refused :closed]
           (mapv (comp :reason second) (filter #(= :retired (first %)) @events)))
    (check "with how long the borrower waited" true
           (every? #(contains? (second %) :waited-ms) (filter #(= :timeouts (first %)) @events)))
    (check "with how long each resource was held" true
           (every? #(contains? (second %) :held-ms) (filter #(= :released (first %)) @events)))
    (check "and the pool keeps the same count"
           {:created 2 :acquired 2 :released 2 :retired 2 :timeouts 1}
           (select-keys (pool/metrics p) [:created :acquired :released :retired :timeouts])))

  (let [p (pool/fixed-pool (fake-connector (atom []))
                           {:pool-name "deaf" :maximum-pool-size 1
                            :metrics-tracker (fn [_ _] (throw (ex-info "metrics are down" {})))})]
    (check "a tracker that throws costs the pool nothing" 1 (:id (pool/acquire p 1000)))
    (pool/close! p))

  (let [legacy (->LegacyPool)]
    (check "a Pool from before 0.7.0 answers metrics with its stats" {:open 1} (pool/metrics legacy))
    (check "and has no name" nil (pool/pool-name legacy))
    (check "is open" false (pool/closed? legacy))
    (check "and not suspended" false (pool/suspended? legacy))
    (check "cannot suspend" :threw (threw #(pool/suspend! legacy)))
    (check "and resumes to nothing" false (pool/resume! legacy)))

  (let [d (ds/pooled-datasource "sqlite::memory:" {:pool-fn (fn [_ _] (->LegacyPool))})]
    (check "a datasource over such a Pool passes its answers through"
           [{:open 1} nil false false]
           [(ds/stats d) (ds/pool-name d) (ds/suspended? d) (ds/resume! d)])
    (check "and its own suspension is refused" :threw (threw #(ds/suspend! d)))
    (ds/close-datasource d)))

(defn- tmp-db [nm]
  (let [f (str (System/getProperty "java.io.tmpdir") "/jolt-db-pool-" nm ".db")]
    (.delete (java.io.File. f))
    f))

(defn- sqlite-checks [check]
  (println "pooled datasources over sqlite")
  (let [inits (atom 0)
        d (ds/pooled-datasource {:dbtype "sqlite" :dbname (tmp-db "a")}
                                {:pool-name "sqlite-a"
                                 :maximum-pool-size 2
                                 :init (fn [c] (swap! inits inc)
                                         (nj/execute! c ["pragma busy_timeout = 2000"]))
                                 :connection-init-sql ["pragma cache_size = -1234"]})]
    (check "a pooled datasource answers instance? DataSource" true
           (instance? javax.sql.DataSource d))
    (nj/execute! d ["create table t (id integer primary key, x integer)"])
    (dotimes [i 20] (nj/execute! d ["insert into t (x) values (?)" i]))
    (check "operations on a pooled datasource share one connection" 1 @inits)
    (check ":connection-init-sql ran on the connection" {:cache_size -1234}
           (nj/execute-one! d ["pragma cache_size"]))
    (check ":init ran on the connection" {:timeout 2000}
           (nj/execute-one! d ["pragma busy_timeout"]))
    (check "the connection went back to the pool"
           {:pool-name "sqlite-a" :maximum-pool-size 2 :minimum-idle 0
            :open 1 :idle 1 :in-use 0 :validating 0 :waiting 0 :suspended false :closed false}
           (ds/stats d))
    (check "a fresh datasource is running" [false true] [(ds/closed? d) (ds/running? d)])
    (check "a datasource answers its pool's name" "sqlite-a" (ds/pool-name d))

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
      (check "a pooled datasource gives out maximum-pool-size connections, then throws SQLException" :sql-timeout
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
    (check "close-datasource closes the pool"
           {:pool-name "sqlite-a" :maximum-pool-size 2 :minimum-idle 0
            :open 0 :idle 0 :in-use 0 :validating 0 :waiting 0 :suspended false :closed true}
           (ds/stats d))
    (check "a closed datasource says so" [true false] [(ds/closed? d) (ds/running? d)])
    (check "acquire after close-datasource throws SQLException" :sql-closed
           (threw #(nj/execute! d ["select 1"]))))

  (let [d (ds/pooled-datasource "sqlite::memory:" {:maximum-pool-size 8})]
    (nj/execute! d ["create table m (x integer)"])
    (nj/execute! d ["insert into m values (1)"])
    (check "a pooled :memory: database is one connection, so it persists" [{:x 1}]
           (nj/execute! d ["select x from m"]))
    (check "its pool is capped at one" 1 (:maximum-pool-size (ds/stats d)))
    (ds/close-datasource d))

  (let [d (ds/pooled-datasource "sqlite::memory:" {:minimum-idle 3})]
    (check "a driver's cap bounds :minimum-idle too" [1 1]
           ((juxt :maximum-pool-size :minimum-idle) (ds/stats d)))
    (ds/close-datasource d))

  (let [inits (atom 0)
        d (ds/pooled-datasource "sqlite::memory:"
                                {:pool-name "ping" :connection-test-query "select 1"
                                 :validate-after-ms 0 :init (fn [_] (swap! inits inc))})]
    (dotimes [_ 3] (nj/execute! d ["select 1"]))
    (check "a passing test query keeps the connection" 1 @inits)
    (check "and counts as no failure" 0 (:validation-failures (ds/metrics d)))
    (ds/close-datasource d))

  (let [inits (atom 0)
        d (ds/pooled-datasource "sqlite::memory:"
                                {:pool-name "broken-ping"
                                 :connection-test-query "select * from no_such_table"
                                 :validate-after-ms 0 :init (fn [_] (swap! inits inc))})]
    (dotimes [_ 3] (nj/execute! d ["select 1"]))
    (check "a failing test query makes every idle connection look dead" 3 @inits)
    (check "and each one counts as a validation failure" 2 (:validation-failures (ds/metrics d)))
    (ds/close-datasource d))

  (doseq [sql ["pragma cache_size = -99" ["pragma cache_size = -99"]]]
    (let [d (ds/pooled-datasource "sqlite::memory:" {:connection-init-sql sql})]
      (check (str ":connection-init-sql as a " (if (string? sql) "string" "vector") " ran")
             {:cache_size -99} (nj/execute-one! d ["pragma cache_size"]))
      (ds/close-datasource d)))

  (let [seen (atom nil)
        d (ds/pooled-datasource "sqlite::memory:"
                                {:connection-init-sql ["pragma cache_size = -4321"]
                                 :init (fn [c] (reset! seen (nj/execute-one! c ["pragma cache_size"])))})]
    (nj/execute! d ["select 1"])
    (check ":init runs after :connection-init-sql" {:cache_size -4321} @seen)
    (ds/close-datasource d))

  ;; :auto-commit false hands out connections that are already in a transaction
  (let [spec {:dbtype "sqlite" :dbname (tmp-db "autocommit")}
        d (ds/pooled-datasource spec {:pool-name "deferred" :maximum-pool-size 2 :auto-commit false})]
    (nj/execute! spec ["create table a (x integer)"])
    (let [c (ds/acquire d)
          sc (jdbc.proto/connection c)]
      (check ":auto-commit false hands out a connection with autocommit off" false (.getAutoCommit sc))
      (nj/execute! c ["insert into a values (1)"])
      (check "a write not yet committed is unseen by the next borrower" []
             (nj/execute! d ["select x from a"]))
      (.commit sc)
      (check "and is seen once committed" [{:x 1}] (nj/execute! d ["select x from a"]))
      (nj/execute! c ["insert into a values (2)"])
      (.close c)
      (check "a borrower that closes without committing is rolled back" [{:x 1}]
             (nj/execute! d ["select x from a"])))
    (with-open [c (ds/acquire d)]
      (nj/with-transaction [tx c]
        (nj/execute! tx ["insert into a values (3)"])))
    (check "with-transaction on such a connection commits" [{:x 1} {:x 3}]
           (nj/execute! d ["select x from a"]))
    (check "and the pool is ready for the next borrower" 0 (:in-use (ds/stats d)))
    (ds/close-datasource d))

  (let [d (ds/pooled-datasource {:dbtype "sqlite" :dbname (tmp-db "ro")}
                                {:pool-name "ro" :maximum-pool-size 1 :read-only true})]
    (with-open [c (ds/acquire d)]
      (check ":read-only true hands out a connection that reads as read-only" true
             (.isReadOnly (jdbc.proto/connection c))))
    (check "put back unchanged, it is kept" [1 1]
           [(:open (ds/stats d)) (:created (ds/metrics d))])
    (with-open [c (ds/acquire d)]
      (.setReadOnly (jdbc.proto/connection c) false))
    (nj/execute! d ["select 1"])
    (check "one whose read-only was changed is replaced, read-only again" [2 true]
           [(:created (ds/metrics d))
            (with-open [c (ds/acquire d)] (.isReadOnly (jdbc.proto/connection c)))])
    (ds/close-datasource d))

  (let [d (ds/pooled-datasource {:vendor "sqlite" :name (tmp-db "ro-wins") :read-only false} {:read-only true})]
    (with-open [c (ds/acquire d)]
      (check "the pool's :read-only wins over the spec's" true
             (.isReadOnly (jdbc.proto/connection c))))
    (ds/close-datasource d))

  (doseq [[label isolation] [["keyword" {:transaction-isolation :read-uncommitted}]
                             ["string" {:transaction-isolation "TRANSACTION_READ_UNCOMMITTED"}]
                             ["int" {:transaction-isolation 1}]]]
    (let [d (ds/pooled-datasource {:dbtype "sqlite" :dbname (tmp-db "iso")}
                                  (merge {:pool-name "iso" :maximum-pool-size 2} isolation))]
      (check (str ":transaction-isolation as a " label " is the level a connection starts at") 1
             (with-open [c (ds/acquire d)]
               (.getTransactionIsolation (jdbc.proto/connection c))))
      (with-open [c (ds/acquire d)]
        (.setTransactionIsolation (jdbc.proto/connection c) 8))
      (let [level (with-open [c (ds/acquire d)]
                    (.getTransactionIsolation (jdbc.proto/connection c)))]
        (check (str "a connection left at another level is replaced, and its replacement starts at the level ("
                    label ")")
               [2 1]
               [(:created (ds/metrics d)) level]))
      (ds/close-datasource d)))

  (let [made (atom nil)
        d (ds/pooled-datasource {:dbtype "sqlite" :dbname ":memory:"}
                                {:pool-fn (fn [connector opts]
                                            (reset! made opts)
                                            (pool/fixed-pool connector opts))})]
    (check ":pool-fn builds the pool" [{:one 1}] (nj/execute! d ["select 1 as one"]))
    (check ":pool-fn is handed the pool options" true (map? @made))
    (check "and not the datasource's own" true
           (not-any? @made [:init :pool-fn :connection-test-query :auto-commit :read-only :transaction-isolation]))
    (ds/close-datasource d))

  (let [d (ds/pooled-datasource "sqlite::memory:" {:allow-pool-suspension true})]
    (check "a datasource suspends its pool" true (ds/suspend! d))
    (check "and says so" true (ds/suspended? d))
    (check "a borrower waits no longer than it asked" :sql-timeout (threw #(ds/acquire d 50)))
    (ds/resume! d)
    (check "and it lends again once resumed" [{:one 1}] (nj/execute! d ["select 1 as one"]))
    (ds/close-datasource d))

  (let [d (ds/open-datasource "sqlite::memory:")]
    (check "a plain datasource has no pool to suspend" :suspension (threw #(ds/suspend! d)))
    (check "and is never suspended" false (ds/suspended? d)))

  (doseq [[label opts want]
          [["renamed" {:max-size 1} ":maximum-pool-size"]
           ["renamed" {:init-sql ["select 1"]} ":connection-init-sql"]
           ["unknown" {:nonsense 1} "unknown datasource option :nonsense"]
           ["malformed" {:connection-test-query [:select 1]} ":connection-test-query"]
           ["malformed" {:transaction-isolation :eventual} ":transaction-isolation"]
           ["malformed" {:auto-commit "yes"} ":auto-commit"]
           ["malformed" {:read-only "yes"} ":read-only"]
           ["malformed" {:init 42} ":init"]
           ["malformed" {:pool-fn 42} ":pool-fn"]
           ["malformed" {:connection-init-sql [1]} ":connection-init-sql"]]]
    (check (str "a " label " datasource option is refused") true
           (boolean (some-> (try (ds/pooled-datasource "sqlite::memory:" opts) nil
                                 (catch IllegalArgumentException e (ex-message e)))
                            (str/includes? want)))))

  (check "the plain datasource still opens per call"
         {:pool-name nil :maximum-pool-size nil :minimum-idle nil
          :open nil :idle nil :in-use nil :validating nil :waiting nil :suspended false :closed false}
         (ds/stats (ds/open-datasource "sqlite::memory:"))))

(defn- hook-driver
  "A pure-Clojure driver whose handle records the SQL it ran, with the pool
  hooks a third-party driver registers. Once a handle is marked dead its
  queries fail, as a dropped connection's do."
  []
  (let [run! (fn [h sql]
                (swap! (:log h) conj sql)
                ;; a dead handle fails, as a dropped connection does
                (when-not @(:alive h)
                  (throw (ex-info "connection is gone" {:jdbc/sql-error true})))
                (case sql
                  "BEGIN" (reset! (:tx h) true)
                  ("COMMIT" "ROLLBACK") (reset! (:tx h) false)
                  nil))]
    {:uri-prefixes ["pooldb:"] :vendor-names #{"pooldb"} :product-name "PoolDB"
     :isolation 2 :returning? false
     :connect (fn [spec] {:spec spec :log (atom []) :tx (atom false) :alive (atom true) :checks (atom 0)})
     :close (fn [h] (swap! (:log h) conj :closed) nil)
     :query-raw (fn [h sql _] (run! h sql) {:labels ["one"] :rows [[1]]})
     :update (fn [h sql _] (run! h sql) 0)
     :execute-any (fn [h sql _] (run! h sql) {:labels [] :rows [] :count 0})
     :execute-batch (fn [_ _ groups] (mapv (constantly {:labels [] :rows [] :count 1}) groups))
     :max-params (fn [_] 100)
     :valid? (fn [h] (swap! (:checks h) inc) @(:alive h))
     :in-transaction? (fn [h] @(:tx h))
     :max-pool-size (fn [spec] (when (clojure.string/includes? spec "single") 1))}))

(defn- driver-hook-checks [check]
  (println "pooling a registered driver through its hooks")
  (shim/register-driver! :pooldb (hook-driver))
  (let [d (ds/pooled-datasource "pooldb:x" {:maximum-pool-size 3 :validate-after-ms 0})
        handle (fn [c] (jolt.host/ref-get (jdbc.proto/connection c) :handle))
        h (with-open [c (ds/acquire d)]
            (nj/execute! c ["BEGIN"])
            (handle c))]
    (check ":in-transaction? lets the pool roll back a raw BEGIN" ["BEGIN" "ROLLBACK"] @(:log h))
    (reset! (:alive h) false)
    (let [h2 (with-open [c (ds/acquire d)] (handle c))]
      (check ":valid? false replaces the idle connection" false (identical? h h2))
      (check "and closes the dead one" :closed (last @(:log h))))
    (check ":max-pool-size is not asked for a spec it does not cap" 3 (:maximum-pool-size (ds/stats d)))
    (ds/close-datasource d))
  (let [d (ds/pooled-datasource "pooldb:single" {:maximum-pool-size 5})]
    (check ":max-pool-size caps the pool" 1 (:maximum-pool-size (ds/stats d)))
    (ds/close-datasource d))

  ;; a driver with no :valid? of its own, checked with a query instead
  (shim/register-driver! :qdb (assoc (dissoc (hook-driver) :valid?)
                                     :uri-prefixes ["qdb:"] :vendor-names #{"qdb"}))
  (let [d (ds/pooled-datasource "qdb:x" {:pool-name "qdb" :maximum-pool-size 2 :validate-after-ms 0
                                         :connection-test-query "select 1"})
        handle (fn [c] (jolt.host/ref-get (jdbc.proto/connection c) :handle))
        h (with-open [c (ds/acquire d)] (handle c))]
    (with-open [c (ds/acquire d)]
      (check "a passing :connection-test-query lets a connection be reused" true (identical? h (handle c))))
    (check "it is asked of the idle connection" ["select 1"] @(:log h))
    (reset! (:alive h) false)
    (let [h2 (with-open [c (ds/acquire d)] (handle c))]
      (check "a connection that fails it is replaced" false (identical? h h2))
      (check "the query is tried, then the connection closed" ["select 1" "select 1" :closed] @(:log h))
      (check "and it counts as a validation failure" 1 (:validation-failures (ds/metrics d))))
    (ds/close-datasource d)))

(defn- pg-checks [check pg-uri]
  (println "pooled datasources over postgres")
  (let [d (ds/pooled-datasource pg-uri {:maximum-pool-size 2 :validate-after-ms 0
                                        :connection-init-sql ["SET application_name = 'jolt-pool'"]})
        pid #(:pid (nj/execute-one! d ["select pg_backend_pid() as pid"]))
        p1 (pid)]
    (check "operations on a pooled postgres datasource share one backend" p1 (pid))
    (check ":connection-init-sql set the session" {:application_name "jolt-pool"}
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
    (ds/close-datasource d))

  (let [d (ds/pooled-datasource pg-uri {:pool-name "pg-ping" :maximum-pool-size 1
                                        :validate-after-ms 0 :connection-test-query "select 1"})
        pid #(:pid (nj/execute-one! d ["select pg_backend_pid() as pid"]))
        p1 (pid)]
    (with-open [c (nj/get-connection pg-uri)]
      (nj/execute! c ["select pg_terminate_backend(?)" p1]))
    (Thread/sleep 100)
    (check "a killed backend is replaced on the strength of a test query" true
           (let [p2 (pid)] (and (some? p2) (not= p1 p2))))
    (check "and the failure is counted" 1 (:validation-failures (ds/metrics d)))
    (ds/close-datasource d))

  (let [d (ds/pooled-datasource pg-uri {:pool-name "pg-iso" :maximum-pool-size 1
                                        :transaction-isolation :serializable})]
    (check "postgres starts connections at the configured :transaction-isolation" "serializable"
           (:transaction_isolation (nj/execute-one! d ["show transaction_isolation"])))
    (ds/close-datasource d))

  (let [d (ds/pooled-datasource pg-uri {:pool-name "pg-deferred" :maximum-pool-size 2 :auto-commit false})]
    (with-open [c (nj/get-connection pg-uri)]
      (nj/execute! c ["drop table if exists pool_ac"])
      (nj/execute! c ["create table pool_ac (x integer)"]))
    (with-open [c (ds/acquire d)]
      (nj/execute! c ["insert into pool_ac values (1)"])
      (check "postgres an uncommitted write is unseen by the next borrower" []
             (nj/execute! d ["select x from pool_ac"]))
      (.commit (jdbc.proto/connection c)))
    (check "and is seen once committed" [{:x 1}] (nj/execute! d ["select x from pool_ac"]))
    (with-open [c (nj/get-connection pg-uri)]
      (nj/execute! c ["drop table pool_ac"]))
    (ds/close-datasource d)))

(defn run [check]
  (option-checks check)
  (generic-checks check)
  (housekeeper-checks check)
  (validation-checks check)
  (upkeep-checks check)
  (leak-checks check)
  (suspension-checks check)
  (metrics-checks check)
  (sqlite-checks check)
  (driver-hook-checks check)
  (when-let [pg-uri (System/getenv "JOLT_TEST_PG_URI")]
    (pg-checks check pg-uri)))
