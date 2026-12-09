DROP TABLE IF EXISTS orders, users;

CREATE TABLE users (
    id bigint PRIMARY KEY,
    email text NOT NULL,
    profile jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE orders (
    id  bigint PRIMARY KEY,
    user_id bigint NOT NULL REFERENCES users(id),
    status text NOT NULL,
    amount numeric(12,2) NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE OR REPLACE FUNCTION seed_rows(n bigint) RETURNS void
LANGUAGE sql AS $$
    INSERT INTO users (id, email, profile)
    SELECT g,
        'user' || g || '@example.com',
        jsonb_build_object(
            'tier', (ARRAY['free', 'pro', 'team'])[1 + g % 3],
            'age', 18 + g % 50
        )
    FROM generate_series(1, n) g;

    INSERT INTO orders (id, user_id, status, amount)
    SELECT 
        g,
        1 + g % n,
        (ARRAY['pending', 'paid', 'shipped', 'refunded'])[1 + g % 4],
        (g % 100000) / 100.0
    FROM generate_series(1, n) g;
$$;

SELECT seed_rows(1000);
