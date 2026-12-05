CREATE TABLE revisions (
  entry_id INTEGER,
  revision_id INTEGER,
  body TEXT,
  UNIQUE (entry_id, revision_id)
) STRICT;
