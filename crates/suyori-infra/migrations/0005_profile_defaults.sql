-- Normalize legacy accounts before enforcing the single-default invariant.
WITH ordered AS (
    SELECT profile_id,
           ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY is_default DESC, created_at, profile_id) = 1 AS chosen
    FROM profiles
)
UPDATE profiles p SET is_default = o.chosen
FROM ordered o WHERE p.profile_id = o.profile_id AND p.is_default <> o.chosen;

CREATE UNIQUE INDEX profiles_one_default ON profiles (user_id) WHERE is_default;
ALTER TABLE profiles ADD COLUMN default_domain TEXT CHECK (default_domain IN ('anime', 'show', 'movie'));
