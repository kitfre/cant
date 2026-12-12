;; Pure workbench operations. Steel already provides sum, take, drop and flatten.
(define (#%data/key k)
  (cond [(symbol? k) (symbol->string k)]
        [(string? k) k]
        [else (error "expected a string or symbol field name")]))

(define (#%data/projection key)
  (if (procedure? key) key
      (let ([k (#%data/key key)]) (lambda (row) (get row k)))))

;;@doc
;; (pluck key rows) — Project a field or function over rows, e.g. (pluck 'score rows).
(define (pluck key rows) (map (#%data/projection key) rows))
;;@doc
;; (flat-map key rows) — Project a field or function returning lists and concatenate one level.
(define (flat-map key rows) (apply append (pluck key rows)))
;;@doc
;; (zip xs ys) — Pair elements in order, stopping at the shorter list.
(define (zip xs ys) (map list xs ys))
;;@doc
;; (enumerate xs) — Return (zero-based index, element) pairs.
(define (enumerate xs) (zip (range 0 (length xs)) xs))

;;@doc
;; (chunks xs n) — Split a list into batches of positive size n; keep a short last batch.
(define (chunks xs n)
  (unless (and (exact-integer? n) (> n 0)) (error "chunks expects a positive integer size"))
  (let loop ([xs xs] [out '()])
    (cond [(null? xs) (reverse out)]
          [(<= (length xs) n) (reverse (cons xs out))]
          [else (loop (drop xs n) (cons (take xs n) out))])))

;;@doc
;; (map-values f record) — Apply f to the values of a hash, preserving keys.
(define (map-values f record)
  (foldl (lambda (k acc) (hash-insert acc k (f (hash-ref record k))))
         (hash) (hash-keys->list record)))

;;@doc
;; (group-by key rows) — Group rows into a hash of lists in input order. A key is a field name or function. Count successful rows per team: (->> rows (filter (lambda (r) (get r 'ok))) (group-by 'team) (map-values length)).
(define (group-by key rows)
  (define project (#%data/projection key))
  (define (add row groups)
    (let* ([k (project row)]
           [group (or (hash-try-get groups k) '())])
      (hash-insert groups k (cons row group))))
  (map-values reverse (foldl add (hash) rows)))

;;@doc
;; (frequencies xs) — Count occurrences by value, e.g. (frequencies (pluck 'team rows)).
(define (frequencies xs)
  (foldl (lambda (x counts)
           (hash-insert counts x (+ 1 (or (hash-try-get counts x) 0))))
         (hash) xs))

;;@doc
;; (index-by key rows) — Build a hash using a field name or function. The last row wins on duplicate keys.
(define (index-by key rows)
  (define project (#%data/projection key))
  (foldl (lambda (row index) (hash-insert index (project row) row))
         (hash) rows))

;;@doc
;; (distinct-by key rows) — Keep the first row per field value or function result, in input order.
(define (distinct-by key rows)
  (define project (#%data/projection key))
  (let loop ([rows rows] [seen (hash)] [out '()])
    (if (null? rows) (reverse out)
        (let ([k (project (car rows))])
          (if (hash-contains? seen k)
              (loop (cdr rows) seen out)
              (loop (cdr rows) (hash-insert seen k #t) (cons (car rows) out)))))))

;;@doc
;; (distinct xs) — Keep first occurrences in input order.
(define (distinct xs) (distinct-by (lambda (x) x) xs))

;;@doc
;; (partition-by key rows) — Split consecutive equal runs by a field name or function. Unlike group-by, returns a list of lists.
(define (partition-by key rows)
  (define project (#%data/projection key))
  (let loop ([rows rows] [prev #f] [run '()] [out '()])
    (if (null? rows)
        (reverse (if (null? run) out (cons (reverse run) out)))
        (let ([k (project (car rows))])
          (if (or (null? run) (equal? prev k))
              (loop (cdr rows) k (cons (car rows) run) out)
              (loop (cdr rows) k (list (car rows)) (cons (reverse run) out)))))))

(define (#%data/less? a b)
  (if (string? a) (string<? a b) (< a b)))

;; Cache projections and take the left row on ties. Steel's callback sort is
;; unstable and quadratic on already-sorted data.
;;@doc
;; (sort-by key rows) — Stable ascending sort by numeric or string field or function. For descending numeric scores: (sort-by (lambda (r) (- (get r 'score))) rows).
(define (sort-by key rows)
  (define (merge left right)
    (let loop ([a left] [b right] [out '()])
      (cond [(null? a) (append (reverse out) b)]
            [(null? b) (append (reverse out) a)]
            [(#%data/less? (caar b) (caar a)) (loop a (cdr b) (cons (car b) out))]
            [else (loop (cdr a) b (cons (car a) out))])))
  (define (order pairs)
    (if (< (length pairs) 2) pairs
        (let ([mid (quotient (length pairs) 2)])
          (merge (order (take pairs mid)) (order (drop pairs mid))))))
  (map cadr (order (zip (pluck key rows) rows))))

(define (#%data/extreme key rows better?)
  (define project (#%data/projection key))
  (when (null? rows) (error "expected a nonempty list"))
  (let loop ([rows (cdr rows)] [best (car rows)] [value (project (car rows))])
    (if (null? rows) best
        (let ([k (project (car rows))])
          (if (better? k value)
              (loop (cdr rows) (car rows) k)
              (loop (cdr rows) best value))))))

;;@doc
;; (min-by key rows) — Return the first row minimizing a numeric or string field or function.
(define (min-by key rows) (#%data/extreme key rows #%data/less?))
;;@doc
;; (max-by key rows) — Return the first row maximizing a numeric or string field or function.
(define (max-by key rows) (#%data/extreme key rows (lambda (a b) (#%data/less? b a))))

;;@doc
;; (select-keys record keys) — Keep only listed string or symbol fields, ignoring missing fields.
(define (select-keys record keys)
  (foldl (lambda (key out)
           (let ([k (#%data/key key)])
             (if (hash-contains? record k) (hash-insert out k (get record k)) out)))
         (hash) keys))

;;@doc
;; (omit-keys record keys) — Remove listed string or symbol fields, ignoring missing fields.
(define (omit-keys record keys)
  (foldl (lambda (k out) (hash-remove out (#%data/key k))) record keys))

;;@doc
;; (merge-records records ...) — Merge records from left to right. Later fields win.
(define (merge-records . records) (foldl hash-union (hash) records))

;;@doc
;; (get-in record path [fallback]) — Follow exact string or symbol fields. Optional fallback applies only when absent, e.g. (get-in row '(meta id) #f).
(define (get-in record path . fallback)
  (when (> (length fallback) 1) (error "get-in expects at most one fallback"))
  (let loop ([value record] [path path])
    (if (null? path) value
        (let ([k (#%data/key (car path))])
          (if (and (pair? fallback) (not (hash-contains? value k)))
              (car fallback)
              (loop (get value k) (cdr path)))))))

;;@doc
;; (update-in record path f) — Return a copy with f applied at an existing path, e.g. (update-in row '(cost) string->number).
(define (update-in record path f)
  (if (null? path) (f record)
      (let ([k (#%data/key (car path))])
        (hash-insert record k (update-in (get record k) (cdr path) f)))))

(define (#%data/sample xs)
  (when (null? xs) (error "expected a nonempty numeric list"))
  (for-each (lambda (x)
              (unless (and (real? x) (finite? x)) (error "expected finite real numbers")))
            xs)
  xs)

;;@doc
;; (mean xs) — Arithmetic mean of a nonempty list of finite numbers.
(define (mean xs) (/ (sum (#%data/sample xs)) (inexact (length xs))))

(define (#%data/deviation xs avg)
  (define (add x total) (let ([d (- x avg)]) (+ total (* d d))))
  (sqrt (/ (foldl add 0.0 xs) (length xs))))

;;@doc
;; (stddev xs) — Population standard deviation (divide by n) of a nonempty list of finite numbers.
(define (stddev xs) (#%data/deviation xs (mean xs)))

;; Linear interpolation at zero-based rank (n - 1) * p / 100 (type 7).
(define (#%data/quantile sorted p)
  (let* ([rank (/ (* (- (length sorted) 1) p) 100.0)]
         [lo (exact (floor rank))]
         [fraction (- rank lo)]
         [a (list-ref sorted lo)])
    (if (= fraction 0) a
        (+ a (* fraction (- (list-ref sorted (+ lo 1)) a))))))

;;@doc
;; (percentile xs p) — Nonempty finite sample, p from 0 to 100; interpolate linearly at zero-based rank (n - 1) * p / 100.
(define (percentile xs p)
  (unless (and (real? p) (finite? p) (<= 0 p) (<= p 100))
    (error "percentile expects a percentage from 0 to 100"))
  (#%data/quantile (sort (#%data/sample xs) <) p))

;;@doc
;; (median xs) — 50th percentile; average the middle pair for even-length lists.
(define (median xs) (percentile xs 50))

;;@doc
;; (stats/describe xs) — Count, sum, mean, min, median, max and population stddev for a nonempty numeric list.
(define (stats/describe xs)
  (let* ([avg (mean xs)] [sorted (sort xs <)])
    (obj (count (length xs)) (sum (sum xs)) (mean avg)
         (min (car sorted)) (median (#%data/quantile sorted 50))
         (max (list-ref sorted (- (length xs) 1))) (stddev (#%data/deviation xs avg)))))
