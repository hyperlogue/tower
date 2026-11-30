CREATE TABLE IF NOT EXISTS session_grants (
    agent TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    scope TEXT NOT NULL CHECK(scope IN ('terminal:control','acp:control')),
    PRIMARY KEY(agent, scope)
);
CREATE TABLE IF NOT EXISTS session_creators (
    child TEXT PRIMARY KEY REFERENCES agents(id) ON DELETE CASCADE,
    creator TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS children_by_creator ON session_creators(creator);

-- A conversation can resume under the same Tower ID. Authority belongs
-- to the live registration on both ends of a creator relationship.
CREATE TRIGGER IF NOT EXISTS expire_session_grants
AFTER UPDATE OF ended_at, public_json, pid, pid_start, token_hash ON agents
WHEN (NEW.ended_at IS NOT NULL AND OLD.ended_at IS NULL)
  OR json_extract(NEW.public_json,'$.generation') IS NOT json_extract(OLD.public_json,'$.generation')
  OR NEW.token_hash IS NOT OLD.token_hash
  OR (OLD.ownership='registered' AND OLD.pid IS NOT NULL
      AND (NEW.pid IS NOT OLD.pid OR NEW.pid_start IS NOT OLD.pid_start))
BEGIN
    DELETE FROM session_grants WHERE agent=NEW.id;
    DELETE FROM session_creators WHERE child=NEW.id OR creator=NEW.id;
END;
