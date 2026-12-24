p.balance >= 0
AND (
  (p.id_payment_date IS NOT NULL
   AND (p.id_decline_date IS NULL OR p.id_payment_date >= p.id_decline_date))
  OR (p.id_payment_date IS NULL AND p.id_decline_date IS NULL
      AND p.amount = 0 AND p.status = 'Posted')
)
