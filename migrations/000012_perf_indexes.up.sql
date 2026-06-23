-- Perf (audit): the rating-summary aggregates filter gigs by hired_user_id (the
-- rated user's completed-as-pro count, and each rater's completed-gig weight).
-- gigs already had idx_gigs_client_id; add the hired_user_id side so those
-- filters use an index instead of full-scanning gigs.
CREATE INDEX IF NOT EXISTS idx_gigs_hired_user
    ON gigs (hired_user_id)
    WHERE hired_user_id IS NOT NULL;
