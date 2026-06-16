-- Pivot (celebrations): service-category taxonomy + provider service packages.
-- service_categories is a self-referential tree (parent_id NULL = top-level).
-- Seeded with the two lead categories (Makeup, Decor) for Bangalore launch.
CREATE TABLE IF NOT EXISTS service_categories (
    id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    slug       TEXT NOT NULL UNIQUE,
    parent_id  UUID REFERENCES service_categories(id) ON DELETE SET NULL,
    name       TEXT NOT NULL,
    sort_order INT NOT NULL DEFAULT 0,
    active      BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_service_categories_parent
    ON service_categories (parent_id, sort_order ASC);
CREATE INDEX IF NOT EXISTS idx_service_categories_active
    ON service_categories (active, sort_order ASC);

INSERT INTO service_categories (slug, name, sort_order, active)
VALUES
    ('makeup', 'Makeup', 1, TRUE),
    ('decor', 'Decor', 2, TRUE)
ON CONFLICT (slug) DO NOTHING;

-- service_packages are a provider's priced offerings under a category.
CREATE TABLE IF NOT EXISTS service_packages (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    provider_id UUID NOT NULL,
    category_id UUID NOT NULL REFERENCES service_categories(id) ON DELETE RESTRICT,
    title       TEXT NOT NULL,
    description TEXT,
    price_minor BIGINT NOT NULL DEFAULT 0,
    currency    TEXT NOT NULL DEFAULT 'INR',
    duration    TEXT,
    active      BOOLEAN NOT NULL DEFAULT TRUE,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_service_packages_provider
    ON service_packages (provider_id, active, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_service_packages_category
    ON service_packages (category_id, active);
