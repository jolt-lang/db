(ns db.pool
  "A generic resource pool, and the two protocols it is built from.

  Connector says how to make and recycle one kind of resource: a database
  connection, usually, but nothing here knows that. Pool is what borrowers see.
  fixed-pool is a Pool over any Connector, with the options and the habits of
  HikariCP's pool: at most :maximum-pool-size resources exist at once, a
  housekeeper keeps :minimum-idle of them ready and retires the ones that have
  sat too long or lived too long, and a borrower that finds the pool full waits
  up to :connection-timeout for one to come back.

  db.datasource/pooled-datasource builds a Connector for a jdbc spec and puts a
  fixed-pool behind a DataSource. A library with its own database implements
  Connector (or just the driver hooks db.jdbc-shim/register-driver! documents)
  to get pooling; one with its own pooling strategy implements Pool and hands it
  to pooled-datasource as :pool-fn."
  (:require [jolt.debug :as debug])
  (:import [java.util.concurrent LinkedBlockingQueue TimeUnit]))

(defprotocol Connector
  (connect [c] "Open a new resource. Throws when it cannot.")
  (valid? [c r] "Whether the idle resource r can still be used. Asked before an idle resource is handed out, and of one that has sat idle for :keepalive-time. It runs on a thread of its own while a borrower waits up to :validation-timeout for it, so it may block.")
  (reset [c r] "Make r ready for its next borrower once one returns it. Truthy keeps it; falsey or a throw destroys it.")
  (destroy [c r] "Close r for good."))

(defprotocol Pool
  (acquire [p] [p timeout-ms] "Borrow a resource, waiting up to timeout-ms (by default :connection-timeout) when none is free.")
  (release [p r] "Give a borrowed resource back.")
  (close! [p] "Stop lending. Idle resources close now, borrowed ones when they come back.")
  (stats [p] "A snapshot: {:pool-name :maximum-pool-size :minimum-idle :open :idle :in-use :validating :waiting :suspended :closed}. :validating are the idle resources being checked, :waiting the borrowers blocked on a free one."))

(defprotocol ManagedPool
  (metrics [p] "stats plus {:housekeeping}, whether the housekeeper thread is running, and the counters {:created :retired :acquired :released :timeouts :validation-failures :validation-timeouts :leaks :housekeeper-errors :connect-failed}.")
  (pool-name [p] "The pool's :pool-name.")
  (closed? [p] "Whether close! has run.")
  (suspended? [p] "Whether the pool is suspended: lending nothing until it resumes.")
  (suspend! [p] "Lend nothing until resume!. Throws unless the pool allows suspension.")
  (resume! [p] "Lend again after suspend!, waking the borrowers that waited."))

(def defaults
  {:pool-name nil
   ;; most resources in the pool at once, borrowed or idle
   :maximum-pool-size 10
   ;; the idle resources the pool keeps ready; 0 opens nothing until it is asked for
   :minimum-idle 0
   ;; how long a borrower waits for a resource
   :connection-timeout 30000
   ;; the most a borrower waits for valid? to answer; 0 waits for as long as it
   ;; takes. Left out, it is kept below a shorter :connection-timeout
   :validation-timeout 5000
   ;; retire a resource that has sat idle this long, but never so many that
   ;; fewer than :minimum-idle are left; 0 or nil never
   :idle-timeout 600000
   ;; retire a resource this old; 0 or nil never
   :max-lifetime 1800000
   ;; ask valid? of a resource that has sat idle this long, so one the network
   ;; dropped is replaced before a borrower needs it; 0 never
   :keepalive-time 0
   ;; report a resource still borrowed after this long, and again every this
   ;; long until it comes back; 0 never
   :leak-detection-threshold 0
   ;; an idle resource is checked with valid? before reuse once it has sat this long
   :validate-after-ms 1000
   ;; how often the housekeeper looks at the pool
   :housekeeping-period-ms 30000
   :allow-pool-suspension false
   ;; (fn [report]) for each leak report; prints it to *err* when nil
   :on-leak nil
   ;; (fn [event info]) as the pool creates, retires, lends and loses resources
   :metrics-tracker nil})

(def option-keys
  "Every option fixed-pool reads."
  (set (keys defaults)))

(def renamed-options
  "What options from before 0.7.0 are called now."
  {:max-size :maximum-pool-size
   :acquire-timeout-ms :connection-timeout
   :max-idle-ms :idle-timeout
   :max-lifetime-ms :max-lifetime
   :init-sql :connection-init-sql})

(def ^:private counted
  "The counters metrics reports."
  [:created :retired :acquired :released :timeouts :validation-failures
   :validation-timeouts :leaks :housekeeper-errors :connect-failed])

(defn- counter-of
  "The counter an event counts under, or nil when it is not counted."
  [event]
  (case event
    :leak                :leaks
    :validation-failed   :validation-failures
    :validation-timeout  :validation-timeouts
    (:created :retired :acquired :released :timeouts :housekeeper-errors :connect-failed) event
    nil))

(defn- non-neg-int? [x] (and (integer? x) (not (neg? x))))

(def ^:private value-checks
  {:pool-name #(or (nil? %) (string? %))
   :maximum-pool-size pos-int?
   :minimum-idle non-neg-int?
   :connection-timeout non-neg-int?
   :validation-timeout non-neg-int?
   :idle-timeout #(or (nil? %) (non-neg-int? %))
   :max-lifetime #(or (nil? %) (non-neg-int? %))
   :keepalive-time non-neg-int?
   :leak-detection-threshold non-neg-int?
   :validate-after-ms non-neg-int?
   :housekeeping-period-ms pos-int?
   :allow-pool-suspension boolean?
   :on-leak #(or (nil? %) (ifn? %))
   :metrics-tracker #(or (nil? %) (ifn? %))})

(defn check-options
  "Throw IllegalArgumentException unless every key of `opts` names an option
  (see option-keys) with a value of the right shape. A key renamed before
  0.7.0 is reported with its new name. Returns nil."
  [opts]
  (doseq [[k v] opts]
    (when-not (contains? option-keys k)
      (throw (IllegalArgumentException.
              (str "unknown pool option " k
                   (when-let [now (renamed-options k)] (str ": renamed to " now))))))
    (when-not ((value-checks k) v)
      (throw (IllegalArgumentException. (str k " has an invalid value: " (pr-str v))))))
  nil)

(def ^:private validation-floor
  "A :validation-timeout up to this is fine with any :connection-timeout: less
  would find a live resource dead for answering at network speed. HikariCP's
  least validation timeout."
  250)

(defn- default-validation-timeout
  "The :validation-timeout of a pool not given one."
  [connection-timeout]
  (min (:validation-timeout defaults) (max validation-floor (dec connection-timeout))))

(defn check-config
  "Throw IllegalArgumentException when a complete set of options, defaults
  included, contradicts itself. Returns nil."
  [{:keys [minimum-idle maximum-pool-size connection-timeout validation-timeout
           leak-detection-threshold keepalive-time max-lifetime]}]
  (when (> minimum-idle maximum-pool-size)
    (throw (IllegalArgumentException.
            (str ":minimum-idle (" minimum-idle ") is above :maximum-pool-size ("
                 maximum-pool-size ")"))))
  (when (and (> validation-timeout validation-floor) (>= validation-timeout connection-timeout))
    (throw (IllegalArgumentException.
            (str ":validation-timeout (" validation-timeout
                 ") must be less than :connection-timeout (" connection-timeout ")"))))
  (when (and (pos? leak-detection-threshold) (< leak-detection-threshold 2000))
    (throw (IllegalArgumentException.
            (str ":leak-detection-threshold (" leak-detection-threshold
                 ") must be 0 or at least 2000"))))
  (when (and (pos? keepalive-time) (pos? (or max-lifetime 0)) (>= keepalive-time max-lifetime))
    (throw (IllegalArgumentException.
            (str ":keepalive-time (" keepalive-time
                 ") must be less than :max-lifetime (" max-lifetime ")"))))
  nil)

(defn- now-ms [] (quot (System/nanoTime) 1000000))

(defn- pool-error [msg kind]
  (ex-info msg {:jdbc/sql-error true :jdbc/pool kind}))

;; A pool keeps one queue of what a borrower may take: an idle entry, or one of
;; these, which say the pool has room for one more resource, or that it closed.
;; Every resource in the pool or being opened stands for exactly one of them,
;; so the pool can never grow past :maximum-pool-size, whoever is opening.
(def ^:private slot ::slot)
(def ^:private closed-token ::closed)

(def ^:private serials (atom 0))
(def ^:private pool-counter (atom 0))

;; defined below, in the sections they belong to
(declare ensure-housekeeper! given-up! wake-housekeeper!)

(defn- entry-for
  "A fresh entry for r. :expires-at is when :max-lifetime retires it; like
  HikariCP, a long lifetime is stretched by up to 2.5% at random, so resources
  opened together do not all retire together."
  [{:keys [max-lifetime]} r t]
  {:serial (swap! serials inc)
   :res r
   :born t
   :expires-at (when (and max-lifetime (pos? max-lifetime))
                 (+ t max-lifetime (if (> max-lifetime 10000) (rand-int (quot max-lifetime 40)) 0)))
   :returned t})

(defn- life-over? [entry t]
  (and (:expires-at entry) (>= t (:expires-at entry))))

(defn- untouched-since
  "When entry was last returned or found alive."
  [entry]
  (max (or (:returned entry) 0) (or (:checked-at entry) 0)))

(defn- idle-too-long?
  [{:keys [idle-timeout]} entry t]
  ;; from its return, not from a keepalive check: those would put it off for good
  (and idle-timeout (pos? idle-timeout) (>= (- t (:returned entry)) idle-timeout)))

(defn- idle-entries
  "The idle entries on offer, oldest first."
  [p]
  (into [] (filter map?) (.toArray ^LinkedBlockingQueue (:offers p))))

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

(defn- without-entry [coll entry]
  (vec (remove #(identical? % entry) coll)))

(defn- track
  "Count event, then tell the pool's :metrics-tracker. A tracker that throws is
  ignored: it must not take a borrow down with it."
  [p event info]
  (when-let [counter (counter-of event)]
    (swap! (:state p) update-in [:counters counter] (fnil inc 0)))
  (when-let [f (:metrics-tracker (:opts p))]
    (try (f event info) (catch Throwable _ nil)))
  nil)

(defn- destroy-quietly [connector r]
  (try (destroy connector r) (catch Throwable _ nil))
  nil)

(defn- discard!
  "Destroy entry's resource. Whoever calls it decides what happens to the
  slot the resource stood for."
  [p entry reason]
  (destroy-quietly (:connector p) (:res entry))
  (track p :retired {:resource (:res entry) :reason reason})
  nil)

(defn- retire!
  "Discard entry and give its slot back, so a waiting borrower can open one in
  its place."
  [p entry reason]
  (discard! p entry reason)
  (when-not (:closed @(:state p)) (.offer ^LinkedBlockingQueue (:offers p) slot))
  nil)

(defn- return-entry!
  "Put entry back on offer as idle, unless the pool closed in the meantime.
  Under the pool's lock with close!, so no entry is left behind in a closed
  pool, and with the housekeeper's look at the pool: between leaving :in-use
  and arriving here the pool reads as empty, and a housekeeper that looked
  then has let go of it. So the housekeeper is ensured again once the entry
  is in, in the same hold of the lock."
  [p entry]
  (locking (:guard p)
    (if (:closed @(:state p))
      (discard! p entry :closed)
      (do (.offer ^LinkedBlockingQueue (:offers p) entry)
          (ensure-housekeeper! p))))
  nil)

;; --- lending ----------------------------------------------------------------

(defn- thread-info []
  (let [th (Thread/currentThread)]
    {:name (.getName th) :id (.getId th)}))

(defn- hand-out
  "Record entry as in use and answer its resource. With leak detection on,
  the borrower's thread and the call chain that reached acquire (read there:
  from down here it stops at the protocol method) are kept for the report."
  [p entry frames]
  (let [{:keys [leak-detection-threshold]} (:opts p)
        t (now-ms)
        entry (cond-> (assoc entry :acquired-at t)
                (pos? leak-detection-threshold)
                (assoc :thread (thread-info) :frames frames
                       :leak-due (+ t leak-detection-threshold)))]
    (swap! (:state p) update :in-use conj entry)
    ;; after the entry is in, never before: a housekeeper started earlier can
    ;; run a whole pass, find the pool empty, and let go of it first
    (ensure-housekeeper! p)
    (when (:leak-due entry)
      ;; a report is due a threshold from now: the housekeeper may be asleep
      (wake-housekeeper! p))
    (track p :acquired {:resource (:res entry)})
    (:res entry)))

(defn- open!
  "Open a resource for a slot the caller holds and hand it out. A connect that
  fails gives the slot back before it throws."
  [p frames]
  (let [r (try (connect (:connector p))
               (catch Throwable e
                 (.offer ^LinkedBlockingQueue (:offers p) slot)
                 (throw e)))]
    (track p :created {:resource r})
    (hand-out p (entry-for (:opts p) r (now-ms)) frames)))

(defn- end-check! [p entry]
  (swap! (:state p) update :probing without-entry entry)
  nil)

(defn- start-check
  "Ask the connector whether entry's resource is usable, on a thread of its
  own. The entry counts as :probing until the check ends. Whichever of the pool
  and that thread first moves `owner` off :waiting owns the outcome: the thread
  delivers it to `box`, or, finding the pool has given up on the check,
  disposes of the resource itself."
  [p entry box owner]
  (let [{:keys [connector opts]} p]
    (swap! (:state p) update :probing conj entry)
    (doto (Thread.
           (fn []
             (let [outcome (try (if (valid? connector (:res entry)) :ok :dead)
                                 (catch Throwable _ :dead))]
               (if (compare-and-set! owner :waiting :done)
                 (deliver box outcome)
                 (given-up! p entry)))))
      (.setDaemon true)
      (.setName (str (:pool-name opts) "-validation"))
      (.start))
    nil))

(defn- given-up!
  "The pool stopped waiting on entry's check: destroy the resource and give its
  slot back, now that the driver call has returned. Closing a handle while a
  call may still be inside the driver would free it under that call."
  [p entry]
  (end-check! p entry)
  (retire! p entry :validation-timeout))

(defn- await-check
  "Wait up to ms (nil: for as long as it takes) for a check started on entry.
  :ok and :dead leave the entry in the caller's hands; :timeout means the pool
  gave up on it, and the thread running the check will destroy it."
  [p entry box owner ms]
  (let [outcome (if ms (deref box (max 0 ms) ::timeout) (deref box))]
    (if (not= outcome ::timeout)
      (do (end-check! p entry) outcome)
      (do
        ;; a housekeeper that looked as the entry left the queue found the pool
        ;; empty and let go of it
        (ensure-housekeeper! p)
        (if (compare-and-set! owner :waiting :given-up)
          (do (track p :validation-timeout {:resource (:res entry)}) :timeout)
          ;; it answered in the meantime: take the answer, reading it as dead
          ;; should it somehow never arrive, rather than wait on it for good
          (do (end-check! p entry)
              (deref box 1000 :dead)))))))

(defn- check-idle
  "Check an idle entry a borrower is about to be given."
  [p entry]
  (let [{:keys [validation-timeout]} (:opts p)]
    (if (pos? validation-timeout)
      (let [box (promise) owner (atom :waiting)]
        (start-check p entry box owner)
        (await-check p entry box owner validation-timeout))
      (do (swap! (:state p) update :probing conj entry)
          (try (if (valid? (:connector p) (:res entry)) :ok :dead)
               (catch Throwable _ :dead)
               (finally (end-check! p entry)))))))

(defn- take-offer
  "Take an item off the queue: nil when another thread got there first. An
  entry carries a serial of its own, so it is matched only against itself."
  [p item]
  (.remove ^LinkedBlockingQueue (:offers p) item))

(defn- latest
  "The entry returned most recently."
  [entries]
  (reduce (fn [a e] (if (or (nil? a) (> (:returned e) (:returned a))) e a)) nil entries))

(defn- claim-offer
  "What the queue has for a borrower right now: the most recently returned
  entry, else a free slot. nil when it has nothing. Reuse is last-in,
  first-out, as it always was: under light traffic the same resource is lent
  again and again and the others age out, instead of all taking turns and
  none ever standing idle long enough to be retired."
  [p]
  (let [items (vec (.toArray ^LinkedBlockingQueue (:offers p)))
        entries (into [] (filter map?) items)]
    (or (when-let [e (and (seq entries) (latest entries))]
          (when (take-offer p e) e))
        (when (contains? (set items) slot)
          (when (take-offer p slot) slot)))))

(defn- poll-offer
  "The next thing on offer, waiting until deadline for one. nil when nothing
  came in time."
  [p deadline]
  (or (claim-offer p)
      (let [remaining (- deadline (now-ms))]
        (when (pos? remaining)
          (swap! (:waiters p) inc)
          (try (when-not (:closed @(:state p)) ; close! may have counted the waiters already
                 (.poll ^LinkedBlockingQueue (:offers p) remaining TimeUnit/MILLISECONDS))
               (finally (swap! (:waiters p) dec)))))))

(defn- assert-open [p]
  (when (:closed @(:state p))
    (throw (pool-error (str (:pool-name (:opts p)) " is closed") :closed))))

(defn- wait-for-resume
  "A suspended pool lends nothing: wait, up to deadline, for it to resume."
  [p deadline]
  (assert-open p)
  (when-let [resume (:resume @(:state p))]
    (when (= ::timeout (deref resume (max 0 (- deadline (now-ms))) ::timeout))
      ;; close! wakes these waiters too: report that rather than a timeout
      (assert-open p)
      (throw (pool-error (str (:pool-name (:opts p)) " is suspended: no resource free")
                         :timeout)))
    (assert-open p)))

(defn- borrow
  [p started deadline frames]
  (loop []
    (let [{:keys [opts]} p
          {:keys [minimum-idle validate-after-ms]} opts
          t (now-ms)
          item (poll-offer p deadline)]
      (cond
        ;; close! overtook this borrower, whatever it was given
        (:closed @(:state p))
        (do (when (map? item) (discard! p item :closed))
            (assert-open p))

        (nil? item)
        (let [waited (- (now-ms) started)]
          (track p :timeouts {:waited-ms waited})
          (throw (pool-error (str (:pool-name opts) " - resource is not available, request timed out after "
                                  waited " ms (maximum-pool-size " (:maximum-pool-size opts) ")")
                             :timeout)))

        (= item slot)
        (open! p frames)

        ;; past its lifetime, or past :idle-timeout while :minimum-idle others
        ;; are still idle
        (or (life-over? item t)
            (and (idle-too-long? opts item t)
                 (>= (count (idle-entries p)) minimum-idle)))
        (do (discard! p item (if (life-over? item t) :lifetime :idle))
            (open! p frames))

        ;; back so recently that it is trusted without a check
        (< (- t (:returned item)) validate-after-ms)
        (hand-out p item frames)

        :else
        (let [outcome (check-idle p item)]
          (case outcome
            :ok (hand-out p item frames)
            :dead (do (track p :validation-failed {:resource (:res item)})
                      (discard! p item :dead)
                      (open! p frames))
            :timeout (recur)))))))

;; --- leaks ------------------------------------------------------------------

(defn- leak-report
  [p entry t event]
  {:event event
   :pool-name (:pool-name (:opts p))
   :resource (:res entry)
   :held-ms (- t (or (:acquired-at entry) t))
   :thread (:thread entry)
   :frames (:frames entry)
   :report (:leak-reports entry)})

(defn- print-leak
  "The default :on-leak: a line on *err*."
  [{:keys [event pool-name held-ms thread frames]}]
  (binding [*out* *err*]
    (println
     (str pool-name " - resource held for " held-ms " ms"
          (case event
            :leak (str " by thread " (pr-str (:name thread)) ": acquired at")
            :leak-returned " is back in the pool")))
    (when (= :leak event)
      (doseq [frame frames]
        (let [{f :fn file :file line :line} frame]
          (println "   " f (when file (str "(" file ":" line ")"))))))))

(defn- report-leak [p report]
  (let [f (or (:on-leak (:opts p)) print-leak)]
    (try (f report) (catch Throwable _ nil)))
  (track p (:event report) report)
  nil)

(defn- report-leaks!
  "Report every resource still borrowed a threshold after its last report."
  [p]
  (let [{:keys [leak-detection-threshold]} (:opts p)
        t (now-ms)]
    (when (pos? leak-detection-threshold)
      (doseq [entry (:in-use @(:state p))
              :when (and (:leak-due entry) (>= t (:leak-due entry)))]
        ;; due again a threshold after this report was due, so the reports keep
        ;; the threshold's cadence however late the housekeeper came; the ones
        ;; it missed altogether are skipped
        (let [missed (quot (- t (:leak-due entry)) leak-detection-threshold)
              reported (-> entry
                           (update :leak-reports (fnil inc 0))
                           (assoc :leak-due (+ (:leak-due entry)
                                               (* (inc missed) leak-detection-threshold))))]
          ;; recorded first, so the report carries its own number
          (swap! (:state p)
                 (fn [s]
                   (update s :in-use (fn [v] (mapv (fn [e] (if (identical? e entry) reported e)) v)))))
          (report-leak p (leak-report p reported t :leak)))))))

;; --- the housekeeper --------------------------------------------------------

(defn- evict-idle!
  "Retire idle entries past their lifetime, and enough of the ones idle past
  :idle-timeout, oldest first, to leave only :minimum-idle idle."
  [p]
  (let [{:keys [opts]} p
        {:keys [minimum-idle]} opts
        t (now-ms)
        entries (idle-entries p)
        over (max 0 (- (count (remove #(life-over? % t) entries)) minimum-idle))
        doomed (loop [es entries idle-evicted 0 acc []]
                 (if-let [e (first es)]
                   (if (life-over? e t)
                     (recur (next es) idle-evicted (conj acc [e :lifetime]))
                     (if (and (< idle-evicted over) (idle-too-long? opts e t))
                       (recur (next es) (inc idle-evicted) (conj acc [e :idle]))
                       (recur (next es) idle-evicted acc)))
                   acc))]
    (doseq [[entry reason] doomed]
      (when (take-offer p entry)
        (retire! p entry reason)))))

(defn- keep-alive!
  "Check the idle entries that have sat for :keepalive-time. A dead one is
  retired here rather than by the next borrower."
  [p]
  (let [{:keys [opts]} p
        {:keys [keepalive-time validation-timeout]} opts
        t (now-ms)]
    (when (pos? keepalive-time)
      (let [due (into []
                      (comp (filter #(>= (- t (untouched-since %)) keepalive-time))
                            (keep #(when (take-offer p %) %)))
                      (idle-entries p))]
        ;; all the checks start together, so a slow one costs the others none
        ;; of their timeout
        (doseq [[e box owner] (mapv (fn [e]
                                      (let [box (promise) owner (atom :waiting)]
                                        (start-check p e box owner)
                                        [e box owner]))
                                    due)]
          (case (await-check p e box owner
                             (when (pos? validation-timeout)
                               (- validation-timeout (- (now-ms) t))))
            :ok (return-entry! p (assoc e :checked-at (now-ms)))
            :dead (do (track p :validation-failed {:resource (:res e)})
                      (retire! p e :dead))
            :timeout nil))))))

(defn- open-idle!
  "Open a resource for a slot the housekeeper took, to leave it idle in the
  pool. nil when the connect failed; the slot goes back either way."
  [p]
  (let [r (try (connect (:connector p))
               (catch Throwable e
                 (track p :connect-failed {:error e})
                 (when-not (:closed @(:state p))
                   (.offer ^LinkedBlockingQueue (:offers p) slot))
                 nil))]
    (when r
      (track p :created {:resource r})
      (return-entry! p (entry-for (:opts p) r (now-ms)))
      true)))

(defn- fill!
  "Open resources until :minimum-idle are idle, as far as there are free slots.
  A connect that fails is not tried again until the next pass, so a database
  that is down is not hammered."
  [p]
  (let [{:keys [minimum-idle maximum-pool-size]} (:opts p)]
    (loop [tries 0]
      (when (and (< tries maximum-pool-size)
                 (< (count (idle-entries p)) minimum-idle)
                 (not (:closed @(:state p)))
                 (take-offer p slot)
                 (open-idle! p))
        (recur (inc tries))))))

(defn- housekeeper-pass [p]
  (try
    (when-not (or (:closed @(:state p)) (:suspended @(:state p)))
      (evict-idle! p)
      (keep-alive! p)
      (fill! p)
      (report-leaks! p))
    (catch Throwable e
      ;; one bad pass must not take the thread down with it
      (track p :housekeeper-errors {:error e}))))

(defn- wake-after
  "How long the housekeeper may sleep: until the next leak report is due, or a
  whole period. A suspended pool reports nothing until resume! wakes it."
  [p]
  (let [{:keys [housekeeping-period-ms leak-detection-threshold]} (:opts p)
        t (now-ms)
        due (when (and (pos? leak-detection-threshold) (not (:suspended @(:state p))))
              (seq (keep :leak-due (:in-use @(:state p)))))]
    (max 1 (min housekeeping-period-ms
                (if due (- (apply min due) t) housekeeping-period-ms)))))

(defn- nothing-to-do?
  "The pool is empty and under no minimum."
  [p]
  (let [{:keys [in-use probing]} @(:state p)]
    (and (zero? (:minimum-idle (:opts p)))
         (empty? in-use)
         (empty? probing)
         (empty? (idle-entries p)))))

(defn- deregister-housekeeper [p me]
  (swap! (:housekeeper p) (fn [h] (if (identical? (:thread h) me) nil h))))

(defn- housekeeper-body
  "The housekeeper's loop: a pass, then sleep until something falls due, a
  poke says the dues have changed, or the pool says stop. It lets go of the
  pool once nothing is left to look after, and the next resource opened
  starts a new one."
  [p]
  (let [me (Thread/currentThread)]
    (try
      (loop []
        (housekeeper-pass p)
        ;; A fresh promise every round: one a poke has already delivered would
        ;; wake the next sleep at once. It goes in under the pool's lock and
        ;; before wake-after reads the state, so a poke sent after a change of
        ;; state either wakes this sleep or is seen by the next wake-after.
        (let [wake (promise)
              done (locking (:guard p)
                     (cond
                       ;; stopped while the pass ran
                       (not (identical? (:thread @(:housekeeper p)) me)) :stop
                       (:closed @(:state p)) :stop
                       (nothing-to-do? p) (do (deregister-housekeeper p me) :done)
                       :else (do (swap! (:housekeeper p) assoc :wake wake) nil)))]
          (when-not (or done (= :stop (deref wake (wake-after p) :tick)))
            (recur))))
      (finally (locking (:guard p) (deregister-housekeeper p me))))))

(defn- background-work?
  "Whether anything needs the housekeeper."
  [{:keys [minimum-idle idle-timeout max-lifetime keepalive-time leak-detection-threshold]}]
  (or (pos? minimum-idle) (pos? (or idle-timeout 0)) (pos? (or max-lifetime 0))
      (pos? keepalive-time) (pos? leak-detection-threshold)))

(defn- ensure-housekeeper!
  "Start the housekeeper thread if the pool has work for one. It is a daemon,
  so a pool nobody closed does not hold the process open."
  [p]
  (locking (:guard p)
    (when (and (nil? @(:housekeeper p))
               (not (:closed @(:state p)))
               (background-work? (:opts p)))
      (let [th (Thread. (fn [] (housekeeper-body p)))]
        (.setDaemon th true)
        (.setName th (str (:pool-name (:opts p)) "-housekeeper"))
        ;; registered before it starts, so it always finds itself or a stop
        (reset! (:housekeeper p) {:thread th})
        (.start th))))
  nil)

(defn- wake-housekeeper!
  "Tell the housekeeper that something fell due, so that it sleeps no longer
  than until then."
  [p]
  (when-let [wake (:wake @(:housekeeper p))]
    (deliver wake :poke))
  nil)

(defn- stop-housekeeper! [p]
  (when-let [h (locking (:guard p)
                 (let [h @(:housekeeper p)]
                   (reset! (:housekeeper p) nil)
                   h))]
    (when-let [wake (:wake h)] (deliver wake :stop)))
  nil)

(defrecord FixedPool [connector opts state ^LinkedBlockingQueue offers waiters ^Object guard housekeeper]
  Pool
  (acquire [p] (acquire p (:connection-timeout opts)))
  (acquire [p timeout-ms]
    (let [started (now-ms)
          deadline (+ started (max 0 (long (or timeout-ms (:connection-timeout opts)))))]
      (wait-for-resume p deadline)
      ;; the borrowers' call chain is read here, in the method itself: from
      ;; further down it stops at this method
      (borrow p started deadline
              (when (pos? (:leak-detection-threshold opts))
                (debug/frames (ex-info "acquired" {}))))))
  (release [_ r]
    (when-let [entry (take-in-use state r)]
      (let [t (now-ms)
            closed (:closed @state)
            over (life-over? entry t)]
        (track _ :released {:resource r :held-ms (- t (or (:acquired-at entry) t))})
        (when (pos? (or (:leak-reports entry) 0))
          (report-leak _ (leak-report _ entry t :leak-returned)))
        (if (or closed over (not (try (reset connector r) (catch Throwable _ false))))
          (retire! _ entry (cond closed :closed over :lifetime :else :reset-refused))
          ;; idle from now: until this moment it was anything but
          (return-entry! _ (assoc (dissoc entry :acquired-at :thread :frames :leak-due :leak-reports)
                                  :returned (now-ms))))))
    nil)
  (close! [p]
    (locking guard
      (swap! state assoc :closed true :suspended false)
      (when-let [resume (:resume @state)] (deliver resume :closed))
      (doseq [item (idle-entries p)]
        (when (take-offer p item) (retire! p item :closed)))
      ;; one for each blocked borrower: it wakes to find the pool closed
      (dotimes [_ @waiters] (.offer offers closed-token))
      (stop-housekeeper! p))
    nil)
  (stats [p]
    (let [{:keys [in-use probing closed suspended]} @state
          idle (count (idle-entries p))]
      {:pool-name (:pool-name opts)
       :maximum-pool-size (:maximum-pool-size opts)
       :minimum-idle (:minimum-idle opts)
       :open (+ idle (count in-use) (count probing))
       :idle idle
       :in-use (count in-use)
       :validating (count probing)
       :waiting @waiters
       :suspended suspended
       :closed closed}))
  ManagedPool
  (metrics [p]
    (let [{:keys [counters]} @state]
      (merge (stats p)
             {:housekeeping (boolean @housekeeper)}
             (zipmap counted (map #(get counters % 0) counted)))))
  (pool-name [_] (:pool-name opts))
  (closed? [_] (:closed @state))
  (suspended? [_] (:suspended @state))
  (suspend! [p]
    (when-not (:allow-pool-suspension opts)
      (throw (pool-error (str (:pool-name opts) " does not allow suspension: pass :allow-pool-suspension true")
                         :suspension)))
    (locking guard
      (when-not (or (:closed @state) (:suspended @state))
        (swap! state assoc :suspended true :resume (promise))
        (track p :suspended {:pool-name (:pool-name opts)})))
    (:suspended @state))
  (resume! [p]
    (locking guard
      (when-let [resume (:resume @state)]
        (swap! state assoc :suspended false :resume nil)
        (deliver resume :resumed)
        (wake-housekeeper! p)
        (track p :resumed {:pool-name (:pool-name opts)})))
    (:suspended @state)))

;; A Pool from before these methods existed, or one with no use for them, gets
;; these instead of a missing-method error.
(extend-protocol ManagedPool
  java.lang.Object
  (metrics [p] (stats p))
  (pool-name [_] nil)
  (closed? [_] false)
  (suspended? [_] false)
  (suspend! [_] (throw (ex-info "this Pool does not implement suspend!" {})))
  (resume! [_] false))

(defn fixed-pool
  "A Pool over `connector`. Options, with their defaults in `defaults`:

    :pool-name                    its name in stats and leak reports; generated
    :maximum-pool-size            most resources in the pool at once (10; a
                                  driver may cap it, as sqlite does at 1 for
                                  a :memory: database)
    :minimum-idle                 the idle resources kept ready (0: none until
                                  one is asked for)
    :connection-timeout           how long a borrower waits for a resource
                                  before it throws (30000)
    :validation-timeout           the most a borrower waits for valid? to
                                  answer (5000, or just under a shorter
                                  :connection-timeout; 0 waits for as long as
                                  it takes)
    :idle-timeout                 retire a resource idle this long (600000;
                                  0 or nil never), but never below
                                  :minimum-idle
    :max-lifetime                 retire a resource this old (1800000; 0 or nil
                                  never)
    :keepalive-time               check a resource idle this long (0: never)
    :leak-detection-threshold     report a resource borrowed this long (0:
                                  never; otherwise at least 2000)
    :validate-after-ms            an idle resource older than this is asked
                                  valid? before reuse (1000; 0 asks every time)
    :housekeeping-period-ms       how often the pool retires, checks and
                                  tops up its resources (30000)
    :allow-pool-suspension        whether suspend! is allowed (false)
    :on-leak                      (fn [report]) for each leak report; prints
                                  to *err* when nil
    :metrics-tracker              (fn [event info]) as the pool creates,
                                  lends and loses resources: :created,
                                  :acquired, :released (:held-ms), :retired
                                  (:reason), :timeouts (:waited-ms),
                                  :validation-failed, :validation-timeout,
                                  :leak, :leak-returned, :suspended, :resumed,
                                  :connect-failed, :housekeeper-errors

  No resource is opened until the first acquire, unless :minimum-idle is set.
  An option is refused by name: one from before 0.7.0 with what it is called
  now. Throws IllegalArgumentException."
  ([connector] (fixed-pool connector {}))
  ([connector opts]
    (check-options opts)
    (let [given opts
          opts (merge defaults opts)
          opts (if (contains? given :validation-timeout)
                 opts
                 (assoc opts :validation-timeout
                        (default-validation-timeout (:connection-timeout opts))))
          opts (assoc opts :pool-name (or (:pool-name opts)
                                          (str "db-pool-" (swap! pool-counter inc))))]
      (check-config opts)
      (let [p (->FixedPool connector
                           opts
                           (atom {:in-use [] :probing [] :closed false :suspended false
                                  :resume nil :counters {}})
                           (LinkedBlockingQueue. (vec (repeat (:maximum-pool-size opts) slot)))
                           (atom 0)
                           (Object.)
                           (atom nil))]
        (ensure-housekeeper! p)
        p))))
