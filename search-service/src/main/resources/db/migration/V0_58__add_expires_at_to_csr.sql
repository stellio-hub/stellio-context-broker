ALTER TABLE context_source_registration ADD COLUMN IF NOT EXISTS expires_at timestamp with time zone;
