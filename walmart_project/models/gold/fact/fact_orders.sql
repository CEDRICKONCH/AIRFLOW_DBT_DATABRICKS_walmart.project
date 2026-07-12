SELECT
    order_id,
    order_item_id,
    product_id,
    customer_id,
    store_id,
    employee_id,
    quantity,
    unit_price,
    total_amount,
    line_amount
FROM 
    {{ ref('obt_b') }}