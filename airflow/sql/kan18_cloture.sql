-- Initialisation unique par le propriétaire, après les migrations KAN-25 et KAN-14.
-- Écriture réservée au processus qui constate la fin du traitement.
CREATE TABLE IF NOT EXISTS public.kan18_cloture (
    jour date PRIMARY KEY,
    effectif bigint NOT NULL CHECK (effectif >= 0),
    origine text NOT NULL CHECK (origine IN ('kafka', 'import')),
    reference text NOT NULL CHECK (length(trim(reference)) > 0),
    offsets jsonb,
    confirme_le timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (confirme_le >= ((jour + 1)::timestamp AT TIME ZONE 'UTC')),
    CHECK ((origine = 'import' AND offsets IS NULL) OR
           (origine = 'kafka' AND offsets IS NOT NULL AND
            jsonb_typeof(offsets) = 'object' AND offsets <> '{}'::jsonb))
);
