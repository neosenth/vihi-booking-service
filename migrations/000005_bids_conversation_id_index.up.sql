-- Index for ListActiveJobsForConversation: query bids by conversation_id
CREATE INDEX IF NOT EXISTS idx_bids_conversation_id
ON bids (conversation_id)
WHERE conversation_id IS NOT NULL;
