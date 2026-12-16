CREATE TABLE northstar (
    product_code text PRIMARY KEY,
    description text NOT NULL,
    price_eur text,
    units text NOT NULL,
    currency text NOT NULL,
    price_date text NOT NULL
);

INSERT INTO northstar VALUES
    ('000104', 'Trail Bottle 750 ml', '2.10', '1', 'eur', '2026-10-19'),
    ('000205', 'City Helmet M', '24.00', '1', 'eur', '2026-10-19'),
    ('000306', 'Clip Light', '8.00', '1', 'eur', '2026-10-19');

CREATE TABLE offers (
    provider text NOT NULL,
    product_code text NOT NULL,
    title text NOT NULL,
    currency text NOT NULL,
    pack_units integer NOT NULL,
    quoted_price numeric(18,2) NOT NULL,
    unit_price numeric(18,4) NOT NULL,
    source_date date NOT NULL,
    PRIMARY KEY (provider, product_code)
);
