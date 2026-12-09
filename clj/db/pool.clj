(ns db.pool
  "A generic resource pool, and the two protocols it is built from.

  Connector says how to make and recycle one kind of resource: a database
  connection, usually, but nothing here knows that. Pool is what borrowers see.
  fixed-pool is a Pool over any Connector: at most :max-size resources exist at
  once, idle ones are reused most-recently-returned first, and a borrower that
  finds the pool full waits up to :acquire-timeout-ms for one to come back.

  db.datasource/pooled-datasource builds a Connector for a jdbc spec and puts a
  fixed-pool behind a DataSource. A library with its own database implements
  Connector (or just the driver hooks db.jdbc-shim/register-driver! documents)
  to get pooling; one with its own pooling strategy implements Pool and hands it
  to pooled-datasource as :pool-fn."
  (:import [java.util.concurrent Semaphore TimeUnit]))

(defprotocol Connector
  (connect [c] "Open a new resource. Throws when it cannot.")
  (valid? [c r] "Whether the idle resource r can still be used. Asked before an idle resource is handed out.")
  (reset [c r] "Make r ready for its next borrower once one returns it. Truthy keeps it; falsey or a throw destroys it.")
  (destroy [c r] "Close r for good."))

(defprotocol Pool
  (acquire [p] [p timeout-ms] "Borrow a resource, waiting up to timeout-ms when none is free.")
  (release [p r] "Give a borrowed resource back.")
  (close! [p] "Stop lending. Idle resources close now, borrowed ones when they come back.")
  (stats [p] "{:max-size :open :idle :in-use}"))

(def defaults
  {:max-size 10
   :acquire-timeout-ms 30000
   ;; an idle resource is checked with valid? before reuse once it has sat this long
   :validate-after-ms 1000
   ;; nil means no limit
   :max-idle-ms 600000
   :max-lifetime-ms 1800000})

(defn- now-ms [] (quot (System/nanoTime) 1000000))

(defn- pool-error [msg kind]
  (ex-info msg {:jdbc/sql-error true :jdbc/pool kind}))

(defn- destroy-quietly [connector r]
  (try (destroy connector r) (catch Exception _ nil))
  nil)

(defn- expired? [{:keys [max-idle-ms max-lifetime-ms]} {:keys [born returned]} t]
  (or (and max-lifetime-ms (>= (- t born) max-lifetime-ms))
      (and max-idle-ms returned (>= (- t returned) max-idle-ms))))

(defn- usable? [connector opts entry t]
  (and (not (expired? opts entry t))
       (or (< (- t (:returned entry)) (:validate-after-ms opts))
           (try (boolean (valid? connector (:res entry))) (catch Exception _ false)))))

(defn- take-in-use
  "Remove r's entry from :in-use and return it. Matched by identity, so two
  resources that compare equal are still told apart."
  [state r]
  (let [hit (volatile! nil)]
    (swap! state (fn [s]
                   (let [[found rest] (reduce (fn [[f acc] e]
                                                (if (and (nil? f) (identical? (:res e) r))
                                                  [e acc]
                                                  [f (conj acc e)]))
                                              [nil []] (:in-use s))]
                     (vreset! hit found)
                     (if found (assoc s :in-use rest) s))))
    @hit))

(defn- pop-idle [state]
  (let [[old _] (swap-vals! state (fn [s] (if (seq (:idle s)) (update s :idle pop) s)))]
    (peek (:idle old))))

(defn- borrow [connector opts state ^Semaphore sem]
  (loop []
    (let [t (now-ms)]
      (if-let [entry (pop-idle state)]
        (if (usable? connector opts entry t)
          (do (swap! state update :in-use conj entry) (:res entry))
          (do (destroy-quietly connector (:res entry)) (recur)))
        (let [r (try (connect connector)
                     (catch Throwable e (.release sem) (throw e)))]
          (swap! state update :in-use conj {:res r :born t})
          r)))))

(defrecord FixedPool [connector opts state ^Semaphore sem]
  Pool
  (acquire [p] (acquire p (:acquire-timeout-ms opts)))
  (acquire [_ timeout-ms]
    (when (:closed @state) (throw (pool-error "connection pool is closed" :closed)))
    (when-not (.tryAcquire sem (long timeout-ms) TimeUnit/MILLISECONDS)
      (throw (pool-error (str "connection pool exhausted: no connection free after "
                              timeout-ms " ms (max-size " (:max-size opts) ")")
                         :timeout)))
    ;; close! may have run while this borrower waited
    (when (:closed @state)
      (.release sem)
      (throw (pool-error "connection pool is closed" :closed)))
    (borrow connector opts state sem))
  (release [_ r]
    (when-let [entry (take-in-use state r)]
      (try
        (let [keep? (and (not (:closed @state))
                         (not (expired? opts entry (now-ms)))
                         (try (reset connector r) (catch Exception _ false)))]
          (if keep?
            (let [[old _] (swap-vals! state (fn [s] (if (:closed s) s
                                                        (update s :idle conj (assoc entry :returned (now-ms))))))]
              ;; lost a race with close!: the entry never went in
              (when (:closed old) (destroy-quietly connector r)))
            (destroy-quietly connector r)))
        (finally (.release sem))))
    nil)
  (close! [_]
    (let [[old _] (swap-vals! state (fn [s] (assoc s :closed true :idle [])))]
      (doseq [e (:idle old)] (destroy-quietly connector (:res e))))
    nil)
  (stats [_]
    (let [{:keys [idle in-use]} @state]
      {:max-size (:max-size opts)
       :open (+ (count idle) (count in-use))
       :idle (count idle)
       :in-use (count in-use)})))

(defn fixed-pool
  "A Pool over `connector`. Options, with their defaults in `defaults`:
  :max-size, :acquire-timeout-ms, :validate-after-ms (an idle resource older
  than this is asked valid? before reuse; 0 asks every time), :max-idle-ms and
  :max-lifetime-ms (nil for no limit; a resource past either is closed instead
  of reused). No resource is opened until the first acquire."
  ([connector] (fixed-pool connector {}))
  ([connector opts]
   (let [opts (merge defaults (select-keys opts (keys defaults)))
         opts (update opts :validate-after-ms #(or % 0))]
     (when-not (pos-int? (:max-size opts))
       (throw (IllegalArgumentException. (str ":max-size must be a positive integer, got " (:max-size opts)))))
     (->FixedPool connector opts (atom {:idle [] :in-use [] :closed false})
                  (Semaphore. (int (:max-size opts)) true)))))
