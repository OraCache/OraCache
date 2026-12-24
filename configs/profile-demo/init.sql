\set ON_ERROR_STOP on
\getenv profile_count PROFILE_COUNT
\if :{?profile_count}
\else
\set profile_count 10000
\endif
SELECT CASE WHEN :'profile_count' IN ('10000','100000','1000000') THEN 'true' ELSE 'false' END AS allowed_profile_count \gset
\if :allowed_profile_count
\else
DO $$ BEGIN RAISE EXCEPTION 'Unsupported PROFILE_COUNT'; END $$;
\endif
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
CREATE TABLE profiles (
    id integer PRIMARY KEY,
    full_name text NOT NULL,
    age integer NOT NULL,
    city text NOT NULL,
    bio text NOT NULL
);
INSERT INTO profiles (id, full_name, age, city, bio)
SELECT n, 'Demo Profile ' || n, 18 + n % 63,
       (ARRAY['Paris','Kazan','Berlin','Tokyo','Oslo'])[1 + n % 5],
       (SELECT string_agg(md5(n::text || ':' || part::text), '' ORDER BY part)
        FROM generate_series(1,64) AS part)
FROM generate_series(1,:profile_count) AS n;
ANALYZE profiles;
CREATE TABLE pulse_profiles (LIKE profiles INCLUDING ALL);
INSERT INTO pulse_profiles SELECT * FROM profiles WHERE id>=2;
CREATE INDEX pulse_profiles_changed_idx ON pulse_profiles(id) WHERE city LIKE 'Pulse %';
ANALYZE pulse_profiles;

-- Real social graph: each profile has 100 distinct related profiles. The
-- composite primary key is the index used by per-profile overview reads.
CREATE TABLE profile_connections (
    profile_id integer NOT NULL REFERENCES profiles(id),
    friend_id integer NOT NULL REFERENCES profiles(id),
    kind text NOT NULL CHECK (kind IN ('friend','colleague','family')),
    PRIMARY KEY (profile_id, friend_id),
    CHECK (profile_id <> friend_id)
);
INSERT INTO profile_connections (profile_id,friend_id,kind)
SELECT n, ((n + part * 79 - 1) % :profile_count) + 1,
       (ARRAY['friend','colleague','family'])[1 + part % 3]
FROM generate_series(1,:profile_count) AS n
CROSS JOIN generate_series(1,100) AS part;

-- Activity is separate rather than a synthetic wait; overview aggregates
-- actual stored events into compact counts, using the profile_id index.
CREATE TABLE profile_activity (
    profile_id integer NOT NULL REFERENCES profiles(id),
    seq integer NOT NULL,
    kind text NOT NULL CHECK (kind IN ('post','reaction','comment')),
    PRIMARY KEY (profile_id,seq)
);
INSERT INTO profile_activity (profile_id,seq,kind)
SELECT n, part, (ARRAY['post','reaction','comment'])[1 + (n + part) % 3]
FROM generate_series(1,:profile_count) AS n
CROSS JOIN generate_series(1,30) AS part;
ANALYZE profile_connections;
ANALYZE profile_activity;
