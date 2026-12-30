-- Preserve each legacy grant as a single action when enabling multiple actions.
ALTER TABLE permission
    ALTER COLUMN action TYPE text[] USING ARRAY[action::text],
    ADD COLUMN IF NOT EXISTS title text,
    ADD COLUMN IF NOT EXISTS description text;
