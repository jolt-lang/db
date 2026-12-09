(ns db.pg
  "PostgreSQL driver for jolt, binding the system libpq through jolt.ffi. Exposes
  the surface jdbc.core needs: connect / close / exec / all (rows as keyword-keyed
  maps, numeric columns coerced to jolt numbers). Required statically by its
  callers; a sqlite-only app still never needs libpq present, because loading this
  namespace only declares the bindings and libpq is not touched until one is
  called."
  (:require [jolt.ffi :as ffi]
            [clojure.string :as str]))

;; libpq is declared in deps.edn (:jolt/native, :optional) and loaded by jolt at
;; startup when present. Its absence is only a problem for a program that actually
;; opens a postgres connection: ffi/defcfn resolves a symbol on first call, so this
;; namespace loads either way.
;;
;; The calls that talk to the server (connect, finish, exec, prepare, the
;; pipeline sends, sync and getResult) are bound :blocking: they can wait on the
;; network for as long as a query runs, and a thread waiting inside a call that
;; is not :blocking stays active, so the collector cannot run and every other
;; thread that needs it stalls until the query answers. A :blocking call takes
;; its strings as allocated pointers (with-c-strings below), since a jolt string
;; may move while the thread is deactivated. The calls that only read client
;; memory (status, error text, result accessors, clear) stay as they are.

(ffi/defcfn PQconnectdb        "PQconnectdb"        [:pointer] :pointer :blocking)
(ffi/defcfn PQstatus           "PQstatus"           [:pointer] :int)
(ffi/defcfn PQerrorMessage     "PQerrorMessage"     [:pointer] :string)
(ffi/defcfn PQfinish           "PQfinish"           [:pointer] :void :blocking)
(ffi/defcfn PQexecParams       "PQexecParams"       [:pointer :pointer :int :pointer :pointer :pointer :pointer :int] :pointer :blocking)
(ffi/defcfn PQresultStatus     "PQresultStatus"     [:pointer] :int)
(ffi/defcfn PQresultErrorMessage "PQresultErrorMessage" [:pointer] :string)
(ffi/defcfn PQcmdTuples         "PQcmdTuples"         [:pointer] :string)
(ffi/defcfn PQntuples          "PQntuples"          [:pointer] :int)
(ffi/defcfn PQnfields          "PQnfields"          [:pointer] :int)
(ffi/defcfn PQfname            "PQfname"            [:pointer :int] :string)
(ffi/defcfn PQftype            "PQftype"            [:pointer :int] :uint)
(ffi/defcfn PQgetvalue         "PQgetvalue"         [:pointer :int :int] :string)
(ffi/defcfn PQgetisnull        "PQgetisnull"        [:pointer :int :int] :int)
(ffi/defcfn PQclear            "PQclear"            [:pointer] :void)
(ffi/defcfn PQlibVersion       "PQlibVersion"       [] :int)
(ffi/defcfn PQtransactionStatus "PQtransactionStatus" [:pointer] :int)
(ffi/defcfn PQprepare          "PQprepare"          [:pointer :pointer :pointer :int :pointer] :pointer :blocking)
(ffi/defcfn PQexecPrepared     "PQexecPrepared"     [:pointer :pointer :int :pointer :pointer :pointer :int] :pointer :blocking)
;; pipeline mode, libpq 14+. Bound lazily like the rest, so an older libpq only
;; fails if these are called, and execute-batch checks the version first.
(ffi/defcfn PQsendPrepare      "PQsendPrepare"      [:pointer :pointer :pointer :int :pointer] :int :blocking)
(ffi/defcfn PQsendQueryPrepared "PQsendQueryPrepared" [:pointer :pointer :int :pointer :pointer :pointer :int] :int :blocking)
(ffi/defcfn PQenterPipelineMode "PQenterPipelineMode" [:pointer] :int)
(ffi/defcfn PQexitPipelineMode "PQexitPipelineMode" [:pointer] :int)
(ffi/defcfn PQpipelineSync     "PQpipelineSync"     [:pointer] :int :blocking)
(ffi/defcfn PQgetResult        "PQgetResult"        [:pointer] :pointer :blocking)
;; streaming a result (plan): single-row mode, chunked mode on libpq 17+, and
;; cancelling a query the caller stopped reading
(ffi/defcfn PQsendQueryParams  "PQsendQueryParams"  [:pointer :pointer :int :pointer :pointer :pointer :pointer :int] :int :blocking)
(ffi/defcfn PQsetSingleRowMode "PQsetSingleRowMode" [:pointer] :int)
(ffi/defcfn PQsetChunkedRowsMode "PQsetChunkedRowsMode" [:pointer :int] :int)
(ffi/defcfn PQgetCancel        "PQgetCancel"        [:pointer] :pointer)
(ffi/defcfn PQcancel           "PQcancel"           [:pointer :pointer :int] :int :blocking)
(ffi/defcfn PQfreeCancel       "PQfreeCancel"       [:pointer] :void)

(def ^:private CONNECTION-OK 0)
(def ^:private PGRES-COMMAND-OK 1)
(def ^:private PGRES-TUPLES-OK 2)
(def ^:private PGRES-PIPELINE-SYNC 10)
(def ^:private PGRES-PIPELINE-ABORTED 11)
(def ^:private PGRES-SINGLE-TUPLE 9)
(def ^:private PGRES-TUPLES-CHUNK 12)
(def ^:private PQTRANS-IDLE 0)
(def ^:private PQTRANS-INTRANS 2)
;; column type Oids worth coercing back to jolt numbers/booleans/byte-arrays
(def ^:private int-oids #{20 21 23})            ; int8 / int2 / int4 (+ serial)
(def ^:private float-oids #{700 701})           ; float4 / float8
(def ^:private numeric-oid 1700)                ; numeric -> bigdec (parse-double lost precision)
(def ^:private bool-oid 16)
(def ^:private bytea-oid 17)
(def ^:private uuid-oid 2950)
(def ^:private date-oid 1082)
(def ^:private time-oid 1083)
(def ^:private timetz-oid 1266)
(def ^:private ts-oid 1114)                     ; timestamp without time zone
(def ^:private tstz-oid 1184)                   ; timestamptz
;; array oid -> element oid, for the types worth walking into. Anything not
;; here keeps its raw text form.
(def ^:private array-elem-oid
  {1000 16, 1005 21, 1007 23, 1016 20, 1021 700, 1022 701, 1231 1700
   1009 25, 1014 25, 1015 25, 2951 2950
   1115 1114, 1185 1184, 1182 1082, 1183 1083, 1270 1266})

(defn- with-c-strings
  "Call (apply f ptrs) with each of `strings` copied to NUL-terminated UTF-8
  memory of its own, freed once f returns or throws."
  [strings f]
  (let [ptrs (mapv ffi/string->ptr strings)]
    (try (apply f ptrs)
         (finally (doseq [p ptrs] (ffi/free p))))))

(defn connect [uri]
  (let [conn (with-c-strings [uri] PQconnectdb)]
    (when-not (= CONNECTION-OK (PQstatus conn))
      (let [msg (PQerrorMessage conn)] (PQfinish conn)
        (throw (ex-info (str "pg connect failed: " msg) {:jdbc/sql-error true}))))
    conn))

(defn close [conn] (PQfinish conn) nil)

(declare all-raw)

(defn alive?
  "Whether the connection still answers: libpq only notices a dropped
  connection when it next talks to the server, so this asks it something."
  [conn]
  (and (= CONNECTION-OK (PQstatus conn))
       (try (all-raw conn "SELECT 1" []) true (catch Exception _ false))))

(defn in-transaction?
  "Whether the session is inside a transaction block (open, failed, or in an
  unknown state that only a ROLLBACK can clear)."
  [conn]
  (not= PQTRANS-IDLE (PQtransactionStatus conn)))

;; --- bytea → byte-array ------------------------------------------------------
;; Results are still requested in text format (PQexecParams resultFormat 0), so a
;; bytea column arrives as text in whichever encoding bytea_output names: hex
;; since 9.0, escape on older servers or where it has been set back, so decode
;; handles both. Either encoding is pure ASCII (escape output octal-escapes
;; everything outside printable ASCII), so latin1 recovers the bytes libpq gave
;; us byte for byte. Parameters go the other way in binary, see param-arrays.

(defn- hex-nibble [b]
  (cond (and (>= b 48) (<= b 57))  (- b 48)     ; 0-9
        (and (>= b 97) (<= b 102)) (- b 87)     ; a-f
        (and (>= b 65) (<= b 70))  (- b 55)     ; A-F
        :else (throw (ex-info "invalid hex digit in bytea value" {:byte b}))))

(defn- hex->bytes
  "Decode the hex digits of `src` (the latin1 bytes of a bytea value) from `from`."
  [src from]
  (let [n (quot (- (alength src) from) 2)]
    (byte-array (mapv (fn [i]
                        (let [j (+ from (* 2 i))]
                          (+ (* 16 (hex-nibble (aget src j)))
                             (hex-nibble (aget src (inc j))))))
                      (range n)))))

(defn- escape->bytes
  "Decode bytea escape output: \\\\ is a backslash, \\NNN an octal byte, the rest literal."
  [src]
  (let [n (alength src)]
    (loop [i 0 acc (transient [])]
      (if (>= i n)
        (byte-array (persistent! acc))
        (let [b (aget src i)]
          (cond
            (not (and (= b 92) (< (inc i) n))) (recur (inc i) (conj! acc b))
            (= 92 (aget src (inc i)))          (recur (+ i 2) (conj! acc 92))
            :else (recur (+ i 4)
                         (conj! acc (+ (* 64 (- (aget src (inc i)) 48))
                                       (* 8 (- (aget src (+ i 2)) 48))
                                       (- (aget src (+ i 3)) 48))))))))))

(defn- bytea->bytes [s]
  (let [src (.getBytes s "latin1")]
    (if (and (>= (alength src) 2) (= 92 (aget src 0)) (= 120 (aget src 1)))
      (hex->bytes src 2)
      (escape->bytes src))))

;;; ? -> $N rewriting
;;
;; Which ? counts as a placeholder decides which parameter lands where, so a ?
;; that only looks like one has to be skipped without consuming a number. That
;; means recognising the constructs a ? can hide in: string literals, quoted
;; identifiers, line and block comments, dollar-quoted bodies, and E'' escape
;; strings. Each is skipped whole by the scanner below.

(defn- at
  "The character at `i`, or nil past the end, so callers can compare without
  bounds-checking first."
  [sql len i]
  (when (< i len) (nth sql i)))

(defn- digit? [c] (let [x (int c)] (and (>= x 48) (<= x 57))))

(defn- ident-char? [c]
  (let [x (int c)]
    (or (and (>= x 97) (<= x 122))              ; a-z
        (and (>= x 65) (<= x 90))               ; A-Z
        (and (>= x 48) (<= x 57))               ; 0-9
        (= x 95)                                ; _
        (> x 127))))                            ; postgres allows non-ascii here

(defn token-start?
  "True when `i` begins a token rather than continuing an identifier. Postgres
  allows $ inside an identifier after the first character, so a$b$c is one name
  and not a dollar quote opening, and E only introduces an escape string when it
  stands alone rather than ending a word like date'2020-01-01'. Its own lexer
  draws the line in the same place."
  [sql i]
  (or (zero? i)
      (let [p (nth sql (dec i))]
        (not (or (ident-char? p) (= p \$))))))

(defn- skip-quoted
  "Index just past the run of quote character `q` opening at `i`. A doubled quote
  is an escaped one; `escapes?` additionally honours backslash escapes, which is
  what distinguishes E'...' from a plain literal. An unterminated run ends at the
  end of the statement rather than throwing."
  [sql len i q escapes?]
  (loop [j (inc i)]
    (cond
      (>= j len)                        len
      (and escapes? (= (nth sql j) \\)) (recur (+ j 2))
      (not= (nth sql j) q)              (recur (inc j))
      (= (at sql len (inc j)) q)        (recur (+ j 2))
      :else                             (inc j))))

(defn- skip-line-comment [sql len i]
  (loop [j (+ i 2)]
    (cond (>= j len)                 len
          (= (nth sql j) \newline)   j
          :else                      (recur (inc j)))))

(defn- skip-block-comment
  "Index just past the /* */ comment opening at `i`. Postgres nests these, so
  track depth rather than stopping at the first */."
  [sql len i]
  (loop [j (+ i 2) depth 1]
    (cond
      (>= j len) len
      (and (= (nth sql j) \/) (= (at sql len (inc j)) \*)) (recur (+ j 2) (inc depth))
      (and (= (nth sql j) \*) (= (at sql len (inc j)) \/)) (if (= depth 1)
                                                             (+ j 2)
                                                             (recur (+ j 2) (dec depth)))
      :else (recur (inc j) depth))))

(defn dollar-tag-len
  "Length of the $tag$ that opens at `i`, or nil when this $ does not open a
  dollar quote. The tag follows unquoted-identifier rules, so it cannot start
  with a digit, which is what keeps a positional $1 from being read as one."
  [sql len i]
  (loop [j (inc i)]
    (let [c (at sql len j)]
      (cond
        (nil? c)                        nil
        (= c \$)                        (- (inc j) i)
        (and (= j (inc i)) (digit? c))  nil
        (ident-char? c)                 (recur (inc j))
        :else                           nil))))

(defn skip-dollar-quoted [sql len i taglen]
  (let [tag (subs sql i (+ i taglen))]
    (if-let [close (str/index-of sql tag (+ i taglen))]
      (+ close taglen)
      len)))

(defn pg-placeholders
  "JDBC ? placeholders -> postgres $1..$N. A ? inside a string literal, quoted
  identifier, comment, dollar-quoted body or escape string is left as it is and
  does not consume a number. Collects the pieces and joins them once, so the cost
  is linear in the length of the statement."
  [sql]
  (let [len (count sql)]
    (loop [i 0 from 0 pnum 1 pieces (transient [])]
      (if (>= i len)
        (str/join (persistent! (conj! pieces (subs sql from len))))
        (let [c (nth sql i)
              nxt (at sql len (inc i))]
          (cond
            (= c \?)
            (recur (inc i) (inc i) (inc pnum)
                   (conj! (conj! pieces (subs sql from i)) (str "$" pnum)))

            (= c \') (recur (skip-quoted sql len i \' false) from pnum pieces)
            (= c \") (recur (skip-quoted sql len i \" false) from pnum pieces)

            ;; E'...' / e'...', where a backslash escapes the next character
            (and (or (= c \E) (= c \e)) (= nxt \') (token-start? sql i))
            (recur (skip-quoted sql len (inc i) \' true) from pnum pieces)

            (and (= c \-) (= nxt \-)) (recur (skip-line-comment sql len i) from pnum pieces)
            (and (= c \/) (= nxt \*)) (recur (skip-block-comment sql len i) from pnum pieces)

            (= c \$)
            (if-let [taglen (and (token-start? sql i) (dollar-tag-len sql len i))]
              (recur (skip-dollar-quoted sql len i taglen) from pnum pieces)
              (recur (inc i) from pnum pieces))

            :else (recur (inc i) from pnum pieces)))))))

;; --- parameters --------------------------------------------------------------
;; PQexecParams takes four parallel per-parameter arrays: types (Oids), values,
;; lengths, and formats. Everything goes over as text with its type left for
;; postgres to infer, which is what the server does with a plain query anyway.
;;
;; A byte array is the exception: it goes over in binary with its Oid stated
;; outright as bytea. Stating the type is the point. It means the parameter
;; carries its own type instead of leaning on the statement to supply a bytea
;; column to infer one from, so `select ?` binds a bytea rather than inferring
;; text and handing back the literal the driver sent. Binary also skips the hex
;; encode on the way out, so a large value crosses once as bytes instead of twice
;; the size in ASCII.
(def ^:private INFER-OID 0)              ; 0 = let postgres infer this parameter
(def ^:private TEXT-FORMAT 0)
(def ^:private BINARY-FORMAT 1)

;; a vector parameter goes over as an array literal ({a,"b c"}), its type left
;; for postgres to infer — which usually means a cast at the use site
;; (?::text[]), the shape array-taking SQL is written in anyway.
(defn- pg-array-el [v]
  (cond (nil? v)        "NULL"
        (string? v)     (str "\"" (-> v (str/replace "\\" "\\\\") (str/replace "\"" "\\\"")) "\"")
        (sequential? v) (str "{" (str/join "," (map pg-array-el v)) "}")
        :else           (str v)))
(defn pg-array-literal [xs] (str "{" (str/join "," (map pg-array-el xs)) "}"))

(defn- param-arrays
  "Build PQexecParams' type / value / length / format arrays for `params`.
  Returns [types values lengths formats owned], where owned is every pointer the
  caller must free once the call has returned."
  [params]
  (let [n (count params)]
    (if (zero? n)
      [ffi/null ffi/null ffi/null ffi/null []]
      (let [ps (ffi/sizeof :pointer)
            is (ffi/sizeof :int)
            os (ffi/sizeof :uint)
            types   (ffi/alloc (* n os))
            values  (ffi/alloc (* n ps))
            lengths (ffi/alloc (* n is))
            formats (ffi/alloc (* n is))
            ;; a NULL value pointer is how libpq reads a SQL NULL, so an empty
            ;; byte array still needs a pointer of its own to stay distinct from
            ;; nil — hence the 1-byte floor on a 0-length payload.
            cells (mapv (fn [v]
                          (cond
                            (nil? v)   [INFER-OID ffi/null 0 TEXT-FORMAT]
                            (bytes? v) (let [len (alength v)
                                             p (ffi/alloc (max 1 len))]
                                         (ffi/write-array p v)
                                         [bytea-oid p len BINARY-FORMAT])
                            (sequential? v) [INFER-OID (ffi/string->ptr (pg-array-literal v)) 0 TEXT-FORMAT]
                            :else      [INFER-OID (ffi/string->ptr (str v)) 0 TEXT-FORMAT]))
                        params)]
        (dotimes [i n]
          (let [[oid p len fmt] (nth cells i)]
            (ffi/write types :uint oid (* i os))
            (ffi/write values :pointer p (* i ps))
            (ffi/write lengths :int len (* i is))
            (ffi/write formats :int fmt (* i is))))
        [types values lengths formats
         (into [types values lengths formats]
               (remove (fn [p] (ffi/null? p)) (mapv second cells)))]))))

(defn- run [conn sql params]
  (let [[types values lengths formats owned] (param-arrays params)
        ;; callers write JDBC ? placeholders; postgres wants $1..$N
        res (try
              (with-c-strings [(pg-placeholders sql)]
                (fn [sql*]
                  (PQexecParams conn sql* (count params)
                                types values lengths formats 0)))
              (finally (doseq [p owned] (ffi/free p))))]
    (let [st (PQresultStatus res)]
      (when-not (or (= st PGRES-COMMAND-OK) (= st PGRES-TUPLES-OK))
        (let [msg (PQresultErrorMessage res)] (PQclear res)
          (throw (ex-info (str "pg query failed: " msg)
                          {:sql sql :jdbc/sql-error true}))))
      res)))

(defn exec
  "Run a statement and return the number of rows it affected. Commands that do not
  report a count, DDL among them, give 0 — which is what sqlite3_changes reports
  for those too."
  [conn sql params]
  (let [res (run conn sql params)
        n (PQcmdTuples res)]                     ; must be read before PQclear
    (PQclear res)
    (or (when n (parse-long n)) 0)))

;; --- result value normalization ---------------------------------------------
;; postgres speaks text on the wire here, so every typed column arrives as a
;; string; normalize the ones with conventional Clojure/jolt shapes. Temporal
;; columns become java.time values (jolt-lang/time is a dependency of this
;; library; its classes autoload on first touch) — a deliberate divergence from
;; JDBC's java.sql.Timestamp, which jolt does not model. A value the parser
;; cannot read (postgres 'infinity', for one) keeps its text form rather than
;; throwing on a read path.
(defn- try-parse [f s] (try (f s) (catch Exception _ s)))
(defn- ts->local [s]                     ; "2020-01-02 03:04:05.123456"
  (java.time.LocalDateTime/parse (str/replace-first s " " "T")))
(defn- tstz->odt [s]                     ; "... +00" / "...-06"
  (java.time.OffsetDateTime/parse (str/replace-first s " " "T")))
(defn- timetz->ot [s]
  (let [op (some (fn [i] (when (#{\+ \- \Z} (nth s i)) i)) (range (count s)))]
    (java.time.OffsetTime/of (java.time.LocalTime/parse (subs s 0 op))
                             (java.time.ZoneOffset/of (subs s op)))))

(declare coerce)
(defn- parse-pg-array
  "The text form of an array — {a,\"b,c\",NULL,{...}} with backslash escapes
  inside quotes — as a vector, elements coerced by `elem-oid`."
  [s elem-oid]
  (let [n (count s)
        elem (fn [e] (coerce elem-oid e))]
    (letfn [(quoted [i]                  ; i after the opening quote -> [string j]
              (loop [i i acc []]
                (let [c (when (< i n) (nth s i))]
                  (cond
                    (nil? c) [(apply str acc) i]
                    (= c \\) (recur (+ i 2) (conj acc (nth s (inc i))))
                    (= c \") [(apply str acc) (inc i)]
                    :else (recur (inc i) (conj acc c))))))
            (elems [i]                   ; i at the opening brace -> [vec j]
              (loop [i (inc i) acc []]
                (let [c (when (< i n) (nth s i))]
                  (cond
                    (nil? c) [acc i]
                    (= c \}) [acc (inc i)]
                    (= c \,) (recur (inc i) acc)
                    (= c \{) (let [[v j] (elems i)] (recur j (conj acc v)))
                    (= c \") (let [[e j] (quoted (inc i))] (recur j (conj acc (elem e))))
                    :else (let [j (loop [j i]
                                    (if (and (< j n) (not (contains? #{\, \}} (nth s j))))
                                      (recur (inc j)) j))
                                raw (subs s i j)]
                            (recur j (conj acc (when-not (= raw "NULL") (elem raw)))))))))]
      (first (elems 0)))))

(defn- coerce [oid s]
  (cond (int-oids oid)        (parse-long s)
        (float-oids oid)      (parse-double s)
        (= numeric-oid oid)   (try-parse bigdec s)
        (= bool-oid oid)      (= s "t")
        (= bytea-oid oid)     (bytea->bytes s)
        (= uuid-oid oid)      (or (parse-uuid s) s)
        (= date-oid oid)      (try-parse (fn [v] (java.time.LocalDate/parse v)) s)
        (= time-oid oid)      (try-parse (fn [v] (java.time.LocalTime/parse v)) s)
        (= timetz-oid oid)    (try-parse timetz->ot s)
        (= ts-oid oid)        (try-parse ts->local s)
        (= tstz-oid oid)      (try-parse tstz->odt s)
        (array-elem-oid oid)  (try-parse (fn [v] (parse-pg-array v (array-elem-oid oid))) s)
        :else                 s))

(defn- result-labels [res ncols] (mapv (fn [c] (PQfname res c)) (range ncols)))
(defn- result-oids [res ncols] (mapv (fn [c] (PQftype res c)) (range ncols)))

(defn- read-row
  "Row `r` of a PGresult, its values coerced by column type."
  [res oids r]
  (mapv (fn [c]
          (when (zero? (PQgetisnull res r c))
            (coerce (nth oids c) (PQgetvalue res r c))))
        (range (count oids))))

(defn- read-result
  "Labels + coerced rows off a PGresult with `ncols` fields (caller clears)."
  [res ncols]
  (let [oids (result-oids res ncols)]
    {:labels (result-labels res ncols)
     :rows (mapv (fn [r] (read-row res oids r)) (range (PQntuples res)))}))

(defn all-raw
  "Run `sql` and return {:labels [col-name ...] :rows [[v ...]]}, keeping column
  order for a caller that reads a row by index. `all` is this with the rows turned
  into maps."
  [conn sql params]
  (let [res (run conn sql params)
        out (read-result res (PQnfields res))]
    (PQclear res)
    out))

(defn execute-any
  "Run a statement once; {:labels [...] :rows [[...]] :count n} — rows when the
  result carries fields (SELECT, RETURNING), the affected count otherwise."
  [conn sql params]
  (let [res (run conn sql params)
        ncols (PQnfields res)]
    (if (pos? ncols)
      (let [out (read-result res ncols)]
        (PQclear res)
        (assoc out :count 0))
      (let [n (PQcmdTuples res)]
        (PQclear res)
        {:labels [] :rows [] :count (or (when (seq n) (parse-long n)) 0)}))))

(defn all [conn sql params]
  (let [{:keys [labels rows]} (all-raw conn sql params)
        ks (mapv keyword labels)]
    (mapv (fn [vs] (zipmap ks vs)) rows)))

;; --- batches -------------------------------------------------------------------
;; A batch is one statement run over many parameter groups. It is prepared once
;; (the unnamed statement) and executed per group. With libpq 14+ the executions
;; are pipelined: sent back to back and their results read afterwards, so a batch
;; costs a round trip per chunk rather than one per row, which is what pgjdbc's
;; batches do too.

(def ^:dynamic *pipeline*
  "nil picks pipeline mode when libpq is 14 or newer; true or false forces it."
  nil)

(def ^:private pipeline-chunk
  ;; groups sent before a sync. A blocking connection that writes without
  ;; reading can stall once the server's output fills the socket, so results are
  ;; drained every chunk.
  500)

(defn- pipeline? []
  (if (nil? *pipeline*) (>= (PQlibVersion) 140000) *pipeline*))

(defn- batch-types
  "The Oids the statement is prepared with: bytea where any group passes a byte
  array at that position (it goes over in binary), inferred everywhere else."
  [n groups]
  (let [os (ffi/sizeof :uint)
        types (ffi/alloc (* (max 1 n) os))]
    (dotimes [i n]
      (ffi/write types :uint (if (some #(bytes? (nth % i nil)) groups) bytea-oid INFER-OID) (* i os)))
    types))

(defn- group-result
  "{:labels :rows :count} off a group's PGresult (caller clears)."
  [res]
  (let [ncols (PQnfields res)
        n (PQcmdTuples res)
        cnt (or (when (seq n) (parse-long n)) 0)]
    (if (pos? ncols)
      (assoc (read-result res ncols) :count cnt)
      {:labels [] :rows [] :count cnt})))

(defn- check-result! [res sql]
  (let [st (PQresultStatus res)]
    (when-not (or (= st PGRES-COMMAND-OK) (= st PGRES-TUPLES-OK))
      (let [msg (PQresultErrorMessage res)] (PQclear res)
        (throw (ex-info (str "pg query failed: " msg) {:sql sql :jdbc/sql-error true}))))
    res))

(defn- send-group! [conn group]
  (let [[_ values lengths formats owned] (param-arrays group)
        ok (try
             (with-c-strings [""]
               (fn [stmt]
                 (PQsendQueryPrepared conn stmt (count group) values lengths formats 0)))
             (finally (doseq [p owned] (ffi/free p))))]
    (when-not (= 1 ok)
      (throw (ex-info (str "pg send failed: " (PQerrorMessage conn)) {:jdbc/sql-error true})))))

(defn- drain-to-sync
  "Read results up to the next sync point: [group-results first-error]. NULL
  separates one statement's results from the next; two in a row mean nothing
  is pending, which only a broken connection produces."
  [conn]
  (loop [acc (transient []) err nil nulls 0]
    (let [res (PQgetResult conn)]
      (if (ffi/null? res)
        (if (pos? nulls)
          [(persistent! acc) (or err (str "pg pipeline ended early: " (PQerrorMessage conn)))]
          (recur acc err (inc nulls)))
        (let [st (PQresultStatus res)]
          (cond
            (= st PGRES-PIPELINE-SYNC) (do (PQclear res) [(persistent! acc) err])
            (or (= st PGRES-COMMAND-OK) (= st PGRES-TUPLES-OK))
            (let [r (group-result res)] (PQclear res) (recur (conj! acc r) err 0))
            (= st PGRES-PIPELINE-ABORTED) (do (PQclear res) (recur acc err 0))
            :else (let [msg (PQresultErrorMessage res)]
                    (PQclear res)
                    (recur acc (or err msg) 0))))))))

(defn- batch-pipelined [conn sql groups n types]
  (when-not (= 1 (PQenterPipelineMode conn))
    (throw (ex-info (str "pg could not enter pipeline mode: " (PQerrorMessage conn))
                    {:jdbc/sql-error true})))
  (try
    (when-not (= 1 (with-c-strings ["" sql]
                     (fn [stmt sql*] (PQsendPrepare conn stmt sql* n types))))
      (throw (ex-info (str "pg send failed: " (PQerrorMessage conn)) {:jdbc/sql-error true})))
    (loop [chunks (partition-all pipeline-chunk groups) out [] first? true]
      (if-not (seq chunks)
        out
        (do
          (try
            (doseq [g (first chunks)] (send-group! conn g))
            (catch Exception e
              ;; what was sent still has results coming; read them off so
              ;; the connection can leave pipeline mode
              (PQpipelineSync conn)
              (drain-to-sync conn)
              (throw e)))
          (PQpipelineSync conn)
          (let [[rs err] (drain-to-sync conn)]
            (when err
              (throw (ex-info (str "pg query failed: " err) {:sql sql :jdbc/sql-error true})))
            ;; the first result of the first chunk answers the PREPARE
            (recur (rest chunks) (into out (if first? (rest rs) rs)) false)))))
    (finally (PQexitPipelineMode conn))))

(defn- batch-serial [conn sql groups n types]
  (PQclear (check-result! (with-c-strings ["" sql]
                            (fn [stmt sql*] (PQprepare conn stmt sql* n types)))
                          sql))
  (mapv (fn [g]
          (let [[_ values lengths formats owned] (param-arrays g)
                res (try
                      (with-c-strings [""]
                        (fn [stmt]
                          (PQexecPrepared conn stmt (count g) values lengths formats 0)))
                      (finally (doseq [p owned] (ffi/free p))))]
            (check-result! res sql)
            (let [r (group-result res)] (PQclear res) r)))
        groups))

(defn execute-batch
  "Run `sql` once per parameter group in `groups`, preparing it once. Answers a
  vector of {:labels :rows :count}, one per group.

  Outside a transaction the batch runs inside one, so it lands whole or not at
  all; inside one (however it was opened) it joins it."
  [conn sql groups]
  (if (empty? groups)
    []
    (let [psql (pg-placeholders sql)
          n (count (first groups))
          types (batch-types n groups)
          own-tx? (= PQTRANS-IDLE (PQtransactionStatus conn))]
      (try
        (when own-tx? (exec conn "BEGIN" []))
        (let [out (if (pipeline?)
                    (batch-pipelined conn psql groups n types)
                    (batch-serial conn psql groups n types))]
          (when own-tx? (exec conn "COMMIT" []))
          out)
        (catch Exception e
          (when (and own-tx? (not= PQTRANS-IDLE (PQtransactionStatus conn)))
            (exec conn "ROLLBACK" []))
          (throw e))
        (finally (ffi/free types))))))

(defn max-params
  "The most parameters one statement may carry: the protocol's 16-bit count."
  [_conn]
  65535)

;; --- streaming (plan) ----------------------------------------------------------
;; plan reduces rows as they arrive instead of holding the whole result. Two
;; ways, picked per call:
;;
;; Inside a transaction a query that a cursor can hold runs as DECLARE ... /
;; FETCH n / CLOSE. Between fetches the connection is free, so the reducing fn
;; can run statements on it, and stopping early is one CLOSE.
;;
;; Anywhere else (no transaction, or a statement a cursor refuses, such as
;; INSERT ... RETURNING) the query is sent with PQsendQueryParams and read in
;; single-row mode, or in chunks of n rows on libpq 17+. The connection is busy
;; until the result is read to its end, so stopping early reads the rest off
;; and discards it. A plain query outside a transaction is cancelled first, so
;; that costs no more than a round trip. Nothing is cancelled inside a
;; transaction (it would abort it) or for a data-changing statement (it would
;; undo the change).

(def ^:private default-fetch-size 1000)

(def ^:dynamic *chunked-rows*
  "nil reads a streamed result in chunks when libpq is 17 or newer, row by row
  before that; true or false forces it."
  nil)

(defn- chunked-rows? []
  (if (nil? *chunked-rows*) (>= (PQlibVersion) 170000) *chunked-rows*))

(defn- fetch-size [opts]
  (let [n (:fetch-size opts)]
    (if (and (integer? n) (pos? n)) n default-fetch-size)))

(defn- strip-leading
  "`sql` from its first token on: leading whitespace, comments and opening
  parentheses skipped."
  [sql]
  (let [len (count sql)]
    (loop [i 0]
      (let [c (at sql len i) nxt (at sql len (inc i))]
        (cond
          (nil? c)                          ""
          (or (str/blank? (str c)) (= c \()) (recur (inc i))
          (and (= c \-) (= nxt \-))         (recur (skip-line-comment sql len i))
          (and (= c \/) (= nxt \*))         (recur (skip-block-comment sql len i))
          :else                             (subs sql i))))))

(defn- trim-statement
  "`sql` without the semicolon and whitespace a statement may end in."
  [sql]
  (str/replace sql #"[\s;]+$" ""))

(defn cursor-query?
  "True when DECLARE CURSOR can hold `sql`: a SELECT (not SELECT INTO),
  VALUES or TABLE, or a WITH whose parts only read. The test is by keyword and
  errs towards false, which only costs the cursor."
  [sql]
  (let [s (str/lower-case (strip-leading (trim-statement sql)))]
    (boolean
     (and (not (str/includes? s ";"))
          (or (and (re-find #"^select\b" s) (not (re-find #"\binto\b" s)))
              (re-find #"^(values|table)\b" s)
              (and (re-find #"^with\b" s)
                   (not (re-find #"\b(insert|update|delete|merge|into)\b" s))))))))

(defn- reduce-result
  "Reduce the rows of one PGresult into acc: [acc rf stop?]. rf is made from
  the result's labels on first use; stop? is true once rf answered reduced."
  [res make-rf rf acc]
  (let [ncols (PQnfields res)
        nrows (PQntuples res)]
    (if (zero? nrows)
      [acc rf false]
      (let [rf (or rf (make-rf (result-labels res ncols)))
            oids (result-oids res ncols)]
        (loop [r 0 acc acc]
          (if (= r nrows)
            [acc rf false]
            (let [acc (rf acc (read-row res oids r))]
              (if (reduced? acc) [@acc rf true] (recur (inc r) acc)))))))))

(def ^:private cursor-seq (atom 0))

(defn- reduce-cursor [conn sql params n make-rf init]
  (let [cur (str "jolt_plan_" (swap! cursor-seq inc))
        fetch (str "FETCH FORWARD " n " FROM " cur)]
    (PQclear (run conn (str "DECLARE " cur " NO SCROLL CURSOR FOR " (trim-statement sql)) params))
    (try
      (loop [acc init rf nil]
        (let [res (run conn fetch [])
              nrows (PQntuples res)
              [acc rf stop?] (try (reduce-result res make-rf rf acc)
                                  (finally (PQclear res)))]
          (if (or stop? (< nrows n)) acc (recur acc rf))))
      (finally
        ;; an aborted transaction already dropped the cursor, and CLOSE would
        ;; only fail in place of the error that aborted it
        (when (= PQTRANS-INTRANS (PQtransactionStatus conn))
          (try (PQclear (run conn (str "CLOSE " cur) []))
               (catch Exception _ nil)))))))

(defn- cancel! [conn]
  (let [c (PQgetCancel conn)]
    (when-not (ffi/null? c)
      (let [buf (ffi/alloc 256)]
        (try (PQcancel c buf 256)
             (finally (ffi/free buf) (PQfreeCancel c)))))))

(defn- drain! [conn]
  (loop []
    (let [res (PQgetResult conn)]
      (when-not (ffi/null? res)
        (PQclear res)
        (recur)))))

(defn- reduce-row-mode [conn sql params n cancel? make-rf init]
  (let [[types values lengths formats owned] (param-arrays params)
        sent (try
               (with-c-strings [(pg-placeholders sql)]
                 (fn [sql*]
                   (PQsendQueryParams conn sql* (count params) types values lengths formats 0)))
               (finally (doseq [p owned] (ffi/free p))))]
    (when-not (= 1 sent)
      (throw (ex-info (str "pg query failed: " (PQerrorMessage conn))
                      {:sql sql :jdbc/sql-error true})))
    ;; should the mode not take, the rows arrive as one TUPLES_OK result,
    ;; which is reduced all the same
    (if (chunked-rows?)
      (PQsetChunkedRowsMode conn n)
      (PQsetSingleRowMode conn))
    (let [finished? (volatile! false)]
      (try
        (loop [acc init rf nil err nil]
          (let [res (PQgetResult conn)]
            (if (ffi/null? res)
              (do (vreset! finished? true)
                  (if err
                    (throw (ex-info (str "pg query failed: " err) {:sql sql :jdbc/sql-error true}))
                    acc))
              (let [st (PQresultStatus res)]
                (if (or (= st PGRES-SINGLE-TUPLE) (= st PGRES-TUPLES-CHUNK)
                        (= st PGRES-TUPLES-OK) (= st PGRES-COMMAND-OK))
                  (let [[acc rf stop?] (try (reduce-result res make-rf rf acc)
                                            (finally (PQclear res)))]
                    (if stop? acc (recur acc rf err)))
                  (let [msg (PQresultErrorMessage res)]
                    (PQclear res)
                    (recur acc rf (or err msg))))))))
        (finally
          ;; stopped early or thrown out of: the rest of the result is still
          ;; coming, and the connection takes no other statement until it is read
          (when-not @finished?
            (when cancel? (cancel! conn))
            (drain! conn)))))))

(defn reduce-raw
  "Reduce the rows of `sql` as they arrive, holding at most :fetch-size of them
  (default 1000). (make-rf labels) gives the reducing fn, called as (rf acc
  row-values); a reduced value stops the query early. The cursor or the
  connection's pending result is released however the reduce ends."
  [conn sql params opts make-rf init]
  (let [n (fetch-size opts)
        st (PQtransactionStatus conn)
        reads? (cursor-query? sql)]
    (if (and reads? (= st PQTRANS-INTRANS))
      (reduce-cursor conn sql params n make-rf init)
      (reduce-row-mode conn sql params n (and reads? (= st PQTRANS-IDLE)) make-rf init))))

(defn transaction-status
  "libpq's PQtransactionStatus: 0 idle, 1 a command in progress, 2 in a
  transaction, 3 in a failed transaction, 4 unknown."
  [conn]
  (PQtransactionStatus conn))
