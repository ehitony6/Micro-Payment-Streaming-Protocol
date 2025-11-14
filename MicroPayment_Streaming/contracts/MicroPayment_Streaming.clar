;; Micro-Payment Streaming Protocol
;; A smart contract for continuous payment streams without using block-height

;; Constants
(define-constant contract-owner tx-sender)
(define-constant err-owner-only (err u100))
(define-constant err-not-found (err u101))
(define-constant err-unauthorized (err u102))
(define-constant err-insufficient-balance (err u103))
(define-constant err-invalid-params (err u104))
(define-constant err-stream-active (err u105))
(define-constant err-stream-ended (err u106))
(define-constant err-already-exists (err u107))

;; Data Variables
(define-data-var current-timestamp uint u0)
(define-data-var stream-nonce uint u0)

;; Data Maps
(define-map streams
  { stream-id: uint }
  {
    sender: principal,
    recipient: principal,
    amount-per-second: uint,
    start-time: uint,
    end-time: uint,
    withdrawn: uint,
    active: bool,
    total-amount: uint
  }
)

(define-map user-streams
  { user: principal, index: uint }
  { stream-id: uint }
)

(define-map user-stream-count
  { user: principal }
  { count: uint }
)

(define-map stream-balances
  { stream-id: uint }
  { balance: uint }
)

;; Private Functions

(define-private (get-stream-count (user principal))
  (default-to u0 
    (get count (map-get? user-stream-count { user: user })))
)

(define-private (increment-stream-count (user principal))
  (let ((current-count (get-stream-count user)))
    (map-set user-stream-count 
      { user: user }
      { count: (+ current-count u1) })
    (+ current-count u1))
)

(define-private (calculate-streamed-amount 
  (amount-per-second uint)
  (start-time uint)
  (current-time uint))
  (* amount-per-second (- current-time start-time))
)

;; Read-Only Functions

(define-read-only (get-current-timestamp)
  (var-get current-timestamp)
)

(define-read-only (get-stream (stream-id uint))
  (map-get? streams { stream-id: stream-id })
)

(define-read-only (get-stream-balance (stream-id uint))
  (default-to u0
    (get balance (map-get? stream-balances { stream-id: stream-id })))
)

(define-read-only (get-user-stream-at-index (user principal) (index uint))
  (map-get? user-streams { user: user, index: index })
)

(define-read-only (get-withdrawable-amount (stream-id uint))
  (match (map-get? streams { stream-id: stream-id })
    stream-data
      (let (
        (current-time (var-get current-timestamp))
        (start-time (get start-time stream-data))
        (end-time (get end-time stream-data))
        (withdrawn (get withdrawn stream-data))
        (amount-per-second (get amount-per-second stream-data))
        (active (get active stream-data))
        (effective-time (if (<= current-time end-time)
                          current-time
                          end-time))
      )
      (if (and active (>= current-time start-time))
        (let ((total-streamed (calculate-streamed-amount 
                                amount-per-second 
                                start-time 
                                effective-time)))
          (if (> total-streamed withdrawn)
            (ok (- total-streamed withdrawn))
            (ok u0)))
        (ok u0)))
    (err err-not-found))
)

;; Public Functions

;; Update timestamp (in production, this could be called by an oracle or time-keeper)
(define-public (update-timestamp (new-timestamp uint))
  (begin
    (asserts! (or (is-eq tx-sender contract-owner)
                  (>= new-timestamp (var-get current-timestamp)))
              err-unauthorized)
    (var-set current-timestamp new-timestamp)
    (ok true))
)

;; Create a new payment stream
(define-public (create-stream 
  (recipient principal)
  (amount-per-second uint)
  (duration uint))
  (let (
    (stream-id (var-get stream-nonce))
    (current-time (var-get current-timestamp))
    (end-time (+ current-time duration))
    (total-amount (* amount-per-second duration))
    (sender-count (get-stream-count tx-sender))
    (recipient-count (get-stream-count recipient))
  )
    (asserts! (> amount-per-second u0) err-invalid-params)
    (asserts! (> duration u0) err-invalid-params)
    (asserts! (not (is-eq tx-sender recipient)) err-invalid-params)
    
    ;; Transfer total amount to contract
    (try! (stx-transfer? total-amount tx-sender (as-contract tx-sender)))
    
    ;; Create stream record
    (map-set streams
      { stream-id: stream-id }
      {
        sender: tx-sender,
        recipient: recipient,
        amount-per-second: amount-per-second,
        start-time: current-time,
        end-time: end-time,
        withdrawn: u0,
        active: true,
        total-amount: total-amount
      }
    )
    
    ;; Set stream balance
    (map-set stream-balances
      { stream-id: stream-id }
      { balance: total-amount }
    )
    
    ;; Add to sender's streams
    (map-set user-streams
      { user: tx-sender, index: sender-count }
      { stream-id: stream-id }
    )
    (increment-stream-count tx-sender)
    
    ;; Add to recipient's streams
    (map-set user-streams
      { user: recipient, index: recipient-count }
      { stream-id: stream-id }
    )
    (increment-stream-count recipient)
    
    ;; Increment nonce
    (var-set stream-nonce (+ stream-id u1))
    (ok stream-id))
)

;; Withdraw from stream
(define-public (withdraw-from-stream (stream-id uint))
  (let (
    (stream-data (unwrap! (map-get? streams { stream-id: stream-id }) 
                          err-not-found))
    (withdrawable (unwrap! (get-withdrawable-amount stream-id) 
                           err-not-found))
    (current-balance (get-stream-balance stream-id))
  )
    (asserts! (is-eq tx-sender (get recipient stream-data)) err-unauthorized)
    (asserts! (get active stream-data) err-stream-ended)
    (asserts! (> withdrawable u0) err-insufficient-balance)
    
    ;; Transfer tokens to recipient
    (try! (as-contract (stx-transfer? withdrawable tx-sender (get recipient stream-data))))
    
    ;; Update withdrawn amount
    (map-set streams
      { stream-id: stream-id }
      (merge stream-data { withdrawn: (+ (get withdrawn stream-data) withdrawable) })
    )
    
    ;; Update balance
    (map-set stream-balances
      { stream-id: stream-id }
      { balance: (- current-balance withdrawable) }
    )
    
    (ok withdrawable))
)

;; Cancel stream
(define-public (cancel-stream (stream-id uint))
  (let (
    (stream-data (unwrap! (map-get? streams { stream-id: stream-id }) 
                          err-not-found))
    (current-time (var-get current-timestamp))
    (withdrawable (unwrap! (get-withdrawable-amount stream-id) 
                           err-not-found))
    (current-balance (get-stream-balance stream-id))
  )
    (asserts! (is-eq tx-sender (get sender stream-data)) err-unauthorized)
    (asserts! (get active stream-data) err-stream-ended)
    
    ;; Pay recipient their withdrawable amount
    (if (> withdrawable u0)
      (begin
        (try! (as-contract (stx-transfer? withdrawable tx-sender (get recipient stream-data))))
        (map-set streams
          { stream-id: stream-id }
          (merge stream-data { withdrawn: (+ (get withdrawn stream-data) withdrawable) })))
      true)
    
    ;; Return remaining balance to sender
    (let ((remaining (- current-balance withdrawable)))
      (if (> remaining u0)
        (try! (as-contract (stx-transfer? remaining tx-sender (get sender stream-data))))
        true))
    
    ;; Mark stream as inactive
    (map-set streams
      { stream-id: stream-id }
      (merge stream-data { 
        active: false,
        end-time: current-time
      })
    )
    
    ;; Update balance to 0
    (map-set stream-balances
      { stream-id: stream-id }
      { balance: u0 }
    )
    
    (ok true))
)

;; Get stream details with calculated amounts
(define-read-only (get-stream-details (stream-id uint))
  (match (map-get? streams { stream-id: stream-id })
    stream-data
      (let (
        (withdrawable (unwrap-panic (get-withdrawable-amount stream-id)))
        (balance (get-stream-balance stream-id))
      )
      (ok {
        stream: stream-data,
        withdrawable: withdrawable,
        balance: balance
      }))
    (err err-not-found))
)