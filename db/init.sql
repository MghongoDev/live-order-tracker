CREATE TABLE IF NOT EXISTS orders (
    order_id uuid PRIMARY KEY,
    town text NOT NULL,
    product text NOT NULL,
    qty integer NOT NULL CHECK (qty > 0),
    unit_price integer NOT NULL CHECK (unit_price > 0),
    ts double precision NOT NULL,
    customer text NOT NULL,
    shop text NOT NULL
);

CREATE INDEX IF NOT EXISTS orders_town_product_idx ON orders (town, product);
