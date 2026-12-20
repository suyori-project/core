-- Pending verifier bytes are authenticated with all five callback bindings.
-- Older replicas can still write their short-lived, context-free states.
ALTER TABLE tracker_oauth_states
    ADD COLUMN flow_ciphertext BYTEA,
    ADD COLUMN flow_nonce BYTEA,
    ADD CONSTRAINT authenticated_flow CHECK (
        (flow_ciphertext IS NULL AND flow_nonce IS NULL)
        OR (flow_ciphertext IS NOT NULL AND flow_nonce IS NOT NULL
            AND octet_length(flow_nonce) = 12 AND octet_length(flow_ciphertext) >= 16)
    );
