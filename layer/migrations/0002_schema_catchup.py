from django.db import migrations

# 0001 was regenerated to hold the final schema, but a database created before
# that (production) already has 0001 recorded as applied while still missing
# the columns below. These statements add them if absent and are no-ops on a
# database that already has them (fresh installs, dev), so the model state is
# unchanged.
SQL = """
ALTER TABLE layer_indicators ADD COLUMN IF NOT EXISTS module varchar(50) NULL DEFAULT 'flood';
ALTER TABLE layer_indicators ADD COLUMN IF NOT EXISTS is_raster_available boolean NOT NULL DEFAULT false;
ALTER TABLE layer_indicators ADD COLUMN IF NOT EXISTS raster_polarity boolean NOT NULL DEFAULT true;
ALTER TABLE layer_data ADD COLUMN IF NOT EXISTS module varchar(50) NULL DEFAULT 'flood';
ALTER TABLE layer_data ADD COLUMN IF NOT EXISTS raster_file varchar(500) NULL;
ALTER TABLE layer_indicators ALTER COLUMN module DROP DEFAULT, ALTER COLUMN is_raster_available DROP DEFAULT, ALTER COLUMN raster_polarity DROP DEFAULT;
ALTER TABLE layer_data ALTER COLUMN module DROP DEFAULT;
CREATE INDEX IF NOT EXISTS layer_data_module_9a94f0_idx ON layer_data (module, data_period);
DO $$
DECLARE t text;
BEGIN
  FOREACH t IN ARRAY ARRAY['layer_indicators', 'layer_data'] LOOP
    IF NOT EXISTS (SELECT 1 FROM pg_indexes WHERE tablename = t AND indexdef LIKE '%USING btree (module)%') THEN
      EXECUTE format('CREATE INDEX %I ON %I (module)', t || '_module_idx', t);
      EXECUTE format('CREATE INDEX %I ON %I (module varchar_pattern_ops)', t || '_module_idx_like', t);
    END IF;
  END LOOP;
END $$;
"""


class Migration(migrations.Migration):
    dependencies = [("layer", "0001_initial")]
    operations = [migrations.RunSQL(SQL, reverse_sql=migrations.RunSQL.noop)]
