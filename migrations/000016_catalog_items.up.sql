-- Standardized catalog: admin-curated package-types + combos under a subcategory.
--
-- `catalog_items` sits one level below a service subcategory. kind='service' is a
-- named package-type ("Premium Hair Spa"); kind='combo' bundles several
-- subcategories ("Spa + Botox · save 25%"), whose members live in
-- `catalog_combo_members`. Providers attach their own service_packages to an
-- item (user-service: service_packages.catalog_item_id) and price within the
-- item's [min_price_minor, max_price_minor] caps (0 = no bound). The public
-- ListCatalogItems RPC returns only active items ordered by sort_order.

CREATE TABLE IF NOT EXISTS catalog_items (
    id                       UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    subcategory_id           UUID NOT NULL REFERENCES service_categories(id) ON DELETE CASCADE,
    kind                     TEXT NOT NULL DEFAULT 'service',   -- 'service' | 'combo'
    name                     TEXT NOT NULL,
    description              TEXT NOT NULL DEFAULT '',
    default_duration_minutes INT  NOT NULL DEFAULT 0,
    suggested_price_minor    BIGINT NOT NULL DEFAULT 0,
    min_price_minor          BIGINT NOT NULL DEFAULT 0,         -- 0 = no floor
    max_price_minor          BIGINT NOT NULL DEFAULT 0,         -- 0 = no ceiling
    compare_at_minor         BIGINT NOT NULL DEFAULT 0,         -- struck-through "was" price (combos)
    perks                    TEXT[] NOT NULL DEFAULT '{}',
    image_url                TEXT NOT NULL DEFAULT '',
    sort_order               INT  NOT NULL DEFAULT 0,
    active                   BOOLEAN NOT NULL DEFAULT TRUE,
    created_at               TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at               TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_catalog_items_subcategory_active_sort
    ON catalog_items (subcategory_id, active, sort_order);

-- Members of a combo item (only rows for catalog_items.kind='combo').
CREATE TABLE IF NOT EXISTS catalog_combo_members (
    combo_item_id         UUID NOT NULL REFERENCES catalog_items(id) ON DELETE CASCADE,
    member_subcategory_id UUID NOT NULL REFERENCES service_categories(id) ON DELETE CASCADE,
    sort_order            INT  NOT NULL DEFAULT 0,
    PRIMARY KEY (combo_item_id, member_subcategory_id)
);

CREATE INDEX IF NOT EXISTS idx_catalog_combo_members_combo
    ON catalog_combo_members (combo_item_id, sort_order);
