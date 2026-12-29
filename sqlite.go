package coordination

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

const schema = `
CREATE TABLE IF NOT EXISTS presence (
	workspace TEXT NOT NULL, session TEXT NOT NULL, user TEXT NOT NULL, team TEXT NOT NULL,
	client TEXT NOT NULL, seen INTEGER NOT NULL, PRIMARY KEY (workspace, session));
CREATE TABLE IF NOT EXISTS claims (
	workspace TEXT NOT NULL, resource TEXT NOT NULL, session TEXT NOT NULL, user TEXT NOT NULL,
	team TEXT NOT NULL, note TEXT NOT NULL, expires INTEGER NOT NULL, PRIMARY KEY (workspace, resource, session));
CREATE TABLE IF NOT EXISTS notes (
	workspace TEXT NOT NULL, session TEXT NOT NULL, peer TEXT NOT NULL, resource TEXT NOT NULL,
	PRIMARY KEY (workspace, session, peer, resource));
CREATE TABLE IF NOT EXISTS channels (
	id TEXT PRIMARY KEY, workspace TEXT NOT NULL, kind TEXT NOT NULL, resource TEXT NOT NULL,
	name TEXT NOT NULL, reach TEXT NOT NULL, owner_user TEXT NOT NULL, owner_team TEXT NOT NULL,
	allowed TEXT NOT NULL, created INTEGER NOT NULL, closed INTEGER NOT NULL DEFAULT 0, sealed INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS members (
	channel TEXT NOT NULL, session TEXT NOT NULL, user TEXT NOT NULL, last_read INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (channel, session));
CREATE TABLE IF NOT EXISTS messages (
	id INTEGER PRIMARY KEY AUTOINCREMENT, channel TEXT NOT NULL, session TEXT NOT NULL, user TEXT NOT NULL,
	kind TEXT NOT NULL, body BLOB NOT NULL, at INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS messages_channel ON messages (channel, id);
CREATE TABLE IF NOT EXISTS segments (channel TEXT PRIMARY KEY, body BLOB NOT NULL, count INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS audit (
	id INTEGER PRIMARY KEY AUTOINCREMENT, at INTEGER NOT NULL, workspace TEXT NOT NULL,
	actor TEXT NOT NULL, action TEXT NOT NULL, target TEXT NOT NULL);
`

var addedColumns = []struct{ table, column, definition, backfill string }{
	{"presence", "attrs", "TEXT NOT NULL DEFAULT ''", ""},
	{"claims", "attrs", "TEXT NOT NULL DEFAULT ''", ""},
	{"channels", "owner_attrs", "TEXT NOT NULL DEFAULT ''", ""},
	{"channels", "live_key", "TEXT NOT NULL DEFAULT ''", `UPDATE channels SET live_key=id`},
	{"channels", "active", "INTEGER NOT NULL DEFAULT 0", `UPDATE channels SET active=created`},
	{"members", "team", "TEXT NOT NULL DEFAULT ''", `UPDATE members SET team=COALESCE((SELECT p.team FROM presence p JOIN channels c ON c.workspace=p.workspace WHERE c.id=members.channel AND p.session=members.session), '')`},
	{"members", "attrs", "TEXT NOT NULL DEFAULT ''", ""},
	{"messages", "team", "TEXT NOT NULL DEFAULT ''", `UPDATE messages SET team=COALESCE((SELECT p.team FROM presence p JOIN channels c ON c.workspace=p.workspace WHERE c.id=messages.channel AND p.session=messages.session), '')`},
	{"messages", "attrs", "TEXT NOT NULL DEFAULT ''", ""},
}

const channelColumns = `c.id, c.live_key, c.workspace, c.kind, c.resource, c.name, c.reach, c.owner_user, c.owner_team, c.owner_attrs, c.allowed, c.created, c.active, c.closed, c.sealed`

type sqliteStore struct{ db *sql.DB }

const openWait = 10 * time.Second

// Bounded wait inside one call: SQLite answers busy at once, without its own wait, while another process creates the file.
func openSQLite(path string) (*sqliteStore, error) {
	deadline := time.Now().Add(openWait)
	for {
		s, err := connectSQLite(path)
		var busy *sqlite.Error
		if err == nil || !errors.As(err, &busy) || busy.Code()&0xff != sqlite3.SQLITE_BUSY || time.Now().After(deadline) {
			return s, err
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func connectSQLite(path string) (*sqliteStore, error) {
	db, err := sql.Open("sqlite", "file:"+path+"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_txlock=immediate")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	s := &sqliteStore{db: db}
	if err := s.migrate(context.Background()); err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

func OpenSQLite(path string) (Store, error) { return openSQLite(path) }

func (s *sqliteStore) migrate(ctx context.Context) error {
	return s.tx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, schema); err != nil {
			return err
		}
		for _, c := range addedColumns {
			var n int
			if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM pragma_table_info(?) WHERE name=?`, c.table, c.column).Scan(&n); err != nil {
				return err
			}
			if n > 0 {
				continue
			}
			if _, err := tx.ExecContext(ctx, `ALTER TABLE `+c.table+` ADD COLUMN `+c.column+` `+c.definition); err != nil {
				return fmt.Errorf("add %s.%s: %w", c.table, c.column, err)
			}
			if c.backfill == "" {
				continue
			}
			if _, err := tx.ExecContext(ctx, c.backfill); err != nil {
				return fmt.Errorf("fill %s.%s: %w", c.table, c.column, err)
			}
		}
		_, err := tx.ExecContext(ctx, `CREATE UNIQUE INDEX IF NOT EXISTS channels_live ON channels (workspace, live_key) WHERE closed=0`)
		return err
	})
}

func (s *sqliteStore) Close() error { return s.db.Close() }

func (s *sqliteStore) tx(ctx context.Context, fn func(*sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

func collect[T any](rows *sql.Rows, err error, scan func(*sql.Rows) (T, error)) ([]T, error) {
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []T
	for rows.Next() {
		v, err := scan(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

func millis(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixMilli()
}

func fromMillis(v int64) time.Time {
	if v == 0 {
		return time.Time{}
	}
	return time.UnixMilli(v)
}

func insertAudit(ctx context.Context, tx *sql.Tx, e AuditEvent) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO audit (at, workspace, actor, action, target) VALUES (?,?,?,?,?)`,
		millis(e.At), e.Actor.Workspace, e.Actor.User+"/"+e.Actor.Session, e.Action, e.Target)
	return err
}

func (s *sqliteStore) Audit(ctx context.Context, e AuditEvent) error {
	return s.tx(ctx, func(tx *sql.Tx) error { return insertAudit(ctx, tx, e) })
}

func (s *sqliteStore) Touch(ctx context.Context, who Identity, at time.Time) error {
	return s.tx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `INSERT INTO presence (workspace, session, user, team, client, attrs, seen) VALUES (?,?,?,?,?,?,?)
			ON CONFLICT (workspace, session) DO UPDATE SET user=excluded.user, team=excluded.team, client=excluded.client, attrs=excluded.attrs, seen=excluded.seen`,
			who.Workspace, who.Session, who.User, who.Team, who.Client, who.Attrs, millis(at)); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO members (channel, session, user, team, attrs, last_read)
			SELECT c.id, ?, ?, ?, ?, COALESCE((SELECT MAX(m.id) FROM messages m WHERE m.channel=c.id), 0)
			FROM channels c WHERE c.workspace=? AND c.kind=? AND c.closed=0`,
			who.Session, who.User, who.Team, who.Attrs, who.Workspace, string(KindAnnouncement))
		return err
	})
}

func (s *sqliteStore) Session(ctx context.Context, workspace, session string, since time.Time) (Identity, bool, error) {
	id := Identity{Workspace: workspace, Session: session}
	err := s.db.QueryRowContext(ctx, `SELECT user, team, client, attrs FROM presence WHERE workspace=? AND session=? AND seen>?`,
		workspace, session, millis(since)).Scan(&id.User, &id.Team, &id.Client, &id.Attrs)
	if errors.Is(err, sql.ErrNoRows) {
		return Identity{}, false, nil
	}
	return id, err == nil, err
}

func (s *sqliteStore) Sessions(ctx context.Context, workspace string, since, now time.Time) ([]SessionRecord, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT session, user, team, client, attrs, seen FROM presence
		WHERE workspace=? AND seen>? ORDER BY seen DESC, session`, workspace, millis(since))
	out, err := collect(rows, err, func(r *sql.Rows) (SessionRecord, error) {
		x := SessionRecord{Identity: Identity{Workspace: workspace}}
		var seen int64
		err := r.Scan(&x.Session, &x.User, &x.Team, &x.Client, &x.Attrs, &seen)
		x.Seen = fromMillis(seen)
		return x, err
	})
	if err != nil {
		return nil, err
	}
	type held struct{ session, resource string }
	rows, err = s.db.QueryContext(ctx, `SELECT session, resource FROM claims WHERE workspace=? AND expires>? ORDER BY resource`, workspace, millis(now))
	claims, err := collect(rows, err, func(r *sql.Rows) (held, error) {
		var h held
		return h, r.Scan(&h.session, &h.resource)
	})
	if err != nil {
		return nil, err
	}
	bySession := map[string][]string{}
	for _, h := range claims {
		bySession[h.session] = append(bySession[h.session], h.resource)
	}
	for i := range out {
		out[i].Claims = bySession[out[i].Session]
	}
	return out, nil
}

func (s *sqliteStore) Claim(ctx context.Context, c ClaimRecord, now time.Time, audit AuditEvent) error {
	return s.tx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `DELETE FROM claims WHERE expires<=?`, millis(now)); err != nil {
			return err
		}
		h := c.Holder
		if _, err := tx.ExecContext(ctx, `INSERT INTO claims (workspace, resource, session, user, team, attrs, note, expires) VALUES (?,?,?,?,?,?,?,?)
			ON CONFLICT (workspace, resource, session) DO UPDATE SET user=excluded.user, team=excluded.team, attrs=excluded.attrs, note=excluded.note, expires=excluded.expires`,
			h.Workspace, c.Resource, h.Session, h.User, h.Team, h.Attrs, c.Note, millis(c.Expires)); err != nil {
			return err
		}
		return insertAudit(ctx, tx, audit)
	})
}

func (s *sqliteStore) Release(ctx context.Context, who Identity, resource string, audit AuditEvent) (bool, error) {
	released := false
	err := s.tx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `DELETE FROM claims WHERE workspace=? AND resource=? AND session=?`, who.Workspace, resource, who.Session)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil || n == 0 {
			return err
		}
		released = true
		return insertAudit(ctx, tx, audit)
	})
	return released && err == nil, err
}

func (s *sqliteStore) Claims(ctx context.Context, workspace, resource string, now time.Time) ([]ClaimRecord, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT session, user, team, attrs, note, expires FROM claims WHERE workspace=? AND resource=? AND expires>? ORDER BY session`,
		workspace, resource, millis(now))
	return collect(rows, err, func(r *sql.Rows) (ClaimRecord, error) {
		c := ClaimRecord{Resource: resource, Holder: Identity{Workspace: workspace}}
		var expires int64
		err := r.Scan(&c.Holder.Session, &c.Holder.User, &c.Holder.Team, &c.Holder.Attrs, &c.Note, &expires)
		c.Expires = fromMillis(expires)
		return c, err
	})
}

func (s *sqliteStore) MarkNoted(ctx context.Context, who Identity, peer, resource string) (bool, error) {
	res, err := s.db.ExecContext(ctx, `INSERT OR IGNORE INTO notes (workspace, session, peer, resource) VALUES (?,?,?,?)`,
		who.Workspace, who.Session, peer, resource)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n > 0, err
}

type scanner interface{ Scan(...any) error }

func scanChannel(r scanner, extra ...any) (ChannelRecord, error) {
	var c ChannelRecord
	var kind, reach, allowed string
	var created, active, closed, sealed int64
	dest := append([]any{&c.ID, &c.Key, &c.Workspace, &kind, &c.Resource, &c.Name, &reach, &c.Owner.User, &c.Owner.Team, &c.Owner.Attrs,
		&allowed, &created, &active, &closed, &sealed}, extra...)
	if err := r.Scan(dest...); err != nil {
		return c, err
	}
	c.Kind, c.Reach, c.Owner.Workspace = Kind(kind), Reach(reach), c.Workspace
	if allowed != "" {
		c.Pair = strings.Split(allowed, ",")
	}
	c.Created, c.Active, c.ClosedAt, c.Sealed = fromMillis(created), fromMillis(active), fromMillis(closed), sealed > 0
	return c, nil
}

func (s *sqliteStore) OpenChannel(ctx context.Context, c ChannelRecord, audit AuditEvent) (ChannelRecord, error) {
	var out ChannelRecord
	err := s.tx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `INSERT INTO channels (id, live_key, workspace, kind, resource, name, reach, owner_user, owner_team, owner_attrs, allowed, created, active)
			VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT (workspace, live_key) WHERE closed=0 DO NOTHING`,
			c.ID, c.Key, c.Workspace, string(c.Kind), c.Resource, c.Name, string(c.Reach), c.Owner.User, c.Owner.Team, c.Owner.Attrs,
			strings.Join(c.Pair, ","), millis(c.Created), millis(c.Created)); err != nil {
			return err
		}
		var err error
		if out, err = scanChannel(tx.QueryRowContext(ctx, `SELECT `+channelColumns+` FROM channels c WHERE c.workspace=? AND c.live_key=? AND c.closed=0`, c.Workspace, c.Key)); err != nil {
			return err
		}
		audit.Target = out.ID
		return insertAudit(ctx, tx, audit)
	})
	return out, err
}

func (s *sqliteStore) Channel(ctx context.Context, workspace, id string) (ChannelRecord, error) {
	c, err := scanChannel(s.db.QueryRowContext(ctx, `SELECT `+channelColumns+` FROM channels c WHERE c.id=?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return ChannelRecord{}, fmt.Errorf("%w: channel %s", ErrNotFound, id)
	}
	if err != nil {
		return ChannelRecord{}, err
	}
	if c.Workspace != workspace {
		return ChannelRecord{}, ErrNotVisible
	}
	return c, nil
}

func (s *sqliteStore) OpenChannels(ctx context.Context, workspace string) ([]ChannelRecord, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+channelColumns+` FROM channels c WHERE c.workspace=? AND c.closed=0 ORDER BY c.created, c.id`, workspace)
	return collect(rows, err, func(r *sql.Rows) (ChannelRecord, error) { return scanChannel(r) })
}

func (s *sqliteStore) unsealed(ctx context.Context, before time.Time) ([]ChannelRecord, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+channelColumns+` FROM channels c WHERE c.closed>0 AND c.closed<=? AND c.sealed=0 ORDER BY c.id`, millis(before))
	return collect(rows, err, func(r *sql.Rows) (ChannelRecord, error) { return scanChannel(r) })
}

func (s *sqliteStore) Join(ctx context.Context, workspace, channel string, members []Identity, at time.Time, audit *AuditEvent) error {
	return s.tx(ctx, func(tx *sql.Tx) error {
		if err := liveChannel(ctx, tx, workspace, channel); err != nil {
			return err
		}
		for _, m := range members {
			if _, err := tx.ExecContext(ctx, `INSERT INTO members (channel, session, user, team, attrs) VALUES (?,?,?,?,?)
				ON CONFLICT (channel, session) DO UPDATE SET user=excluded.user, team=excluded.team, attrs=excluded.attrs`,
				channel, m.Session, m.User, m.Team, m.Attrs); err != nil {
				return err
			}
		}
		if _, err := tx.ExecContext(ctx, `UPDATE channels SET active=? WHERE id=?`, millis(at), channel); err != nil {
			return err
		}
		if audit == nil {
			return nil
		}
		return insertAudit(ctx, tx, *audit)
	})
}

func liveChannel(ctx context.Context, tx *sql.Tx, workspace, channel string) error {
	var closed int64
	err := tx.QueryRowContext(ctx, `SELECT closed FROM channels WHERE id=? AND workspace=?`, channel, workspace).Scan(&closed)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: channel %s", ErrNotFound, channel)
	}
	if err != nil {
		return err
	}
	if closed > 0 {
		return ErrClosed
	}
	return nil
}

const memberColumns = `m.session, m.user, m.team, m.attrs, m.last_read`

func scanMember(r scanner, workspace string) (MemberRecord, error) {
	m := MemberRecord{Identity: Identity{Workspace: workspace}}
	return m, r.Scan(&m.Session, &m.User, &m.Team, &m.Attrs, &m.LastRead)
}

func (s *sqliteStore) Member(ctx context.Context, workspace, channel, session string) (MemberRecord, bool, error) {
	m, err := scanMember(s.db.QueryRowContext(ctx, `SELECT `+memberColumns+` FROM members m JOIN channels c ON c.id=m.channel
		WHERE c.workspace=? AND m.channel=? AND m.session=?`, workspace, channel, session), workspace)
	if errors.Is(err, sql.ErrNoRows) {
		return MemberRecord{}, false, nil
	}
	return m, err == nil, err
}

func (s *sqliteStore) Members(ctx context.Context, workspace, channel string) ([]MemberRecord, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+memberColumns+` FROM members m JOIN channels c ON c.id=m.channel
		WHERE c.workspace=? AND m.channel=? ORDER BY m.session`, workspace, channel)
	return collect(rows, err, func(r *sql.Rows) (MemberRecord, error) { return scanMember(r, workspace) })
}

func (s *sqliteStore) MemberClaims(ctx context.Context, workspace, channel string) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT DISTINCT resource FROM claims WHERE workspace=? AND session IN (SELECT session FROM members WHERE channel=?) ORDER BY resource`, workspace, channel)
	return collect(rows, err, func(r *sql.Rows) (string, error) {
		var v string
		return v, r.Scan(&v)
	})
}

func (s *sqliteStore) AppendMessage(ctx context.Context, m MessageRecord, limit int, audit AuditEvent) (int64, error) {
	var id int64
	err := s.tx(ctx, func(tx *sql.Tx) error {
		if err := liveChannel(ctx, tx, m.Workspace, m.Channel); err != nil {
			return err
		}
		var n int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM messages WHERE channel=?`, m.Channel).Scan(&n); err != nil {
			return err
		}
		if n >= limit {
			return ErrChannelFull
		}
		res, err := tx.ExecContext(ctx, `INSERT INTO messages (channel, session, user, team, attrs, kind, body, at) VALUES (?,?,?,?,?,?,?,?)`,
			m.Channel, m.Author.Session, m.Author.User, m.Author.Team, m.Author.Attrs, string(m.Kind), m.Body, millis(m.At))
		if err != nil {
			return err
		}
		if id, err = res.LastInsertId(); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE channels SET active=? WHERE id=?`, millis(m.At), m.Channel); err != nil {
			return err
		}
		return insertAudit(ctx, tx, audit)
	})
	return id, err
}

func (s *sqliteStore) Messages(ctx context.Context, workspace, channel string, after int64, limit int) ([]MessageRecord, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT m.id, m.session, m.user, m.team, m.attrs, m.kind, m.body, m.at FROM messages m JOIN channels c ON c.id=m.channel
		WHERE c.workspace=? AND m.channel=? AND m.id>? ORDER BY m.id LIMIT ?`, workspace, channel, after, limit)
	return collect(rows, err, func(r *sql.Rows) (MessageRecord, error) {
		m := MessageRecord{Workspace: workspace, Channel: channel, Author: Identity{Workspace: workspace}}
		var kind string
		var at int64
		err := r.Scan(&m.ID, &m.Author.Session, &m.Author.User, &m.Author.Team, &m.Author.Attrs, &kind, &m.Body, &at)
		m.Kind, m.At = MessageKind(kind), fromMillis(at)
		return m, err
	})
}

func (s *sqliteStore) MarkRead(ctx context.Context, workspace, channel, session string, upTo int64) error {
	_, err := s.db.ExecContext(ctx, `UPDATE members SET last_read=MAX(last_read, ?) WHERE channel=(SELECT id FROM channels WHERE id=? AND workspace=?) AND session=?`,
		upTo, channel, workspace, session)
	return err
}

func (s *sqliteStore) Unread(ctx context.Context, workspace, session string) ([]UnreadRecord, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+channelColumns+`, x.session, x.user, x.team, x.attrs, COUNT(x.id) FROM members m
		JOIN channels c ON c.id=m.channel
		JOIN messages x ON x.channel=m.channel AND x.id>m.last_read AND x.session<>m.session
		WHERE m.session=? AND c.workspace=? GROUP BY c.id, x.session, x.user, x.team, x.attrs ORDER BY c.id, x.session`, session, workspace)
	return collect(rows, err, func(r *sql.Rows) (UnreadRecord, error) {
		u := UnreadRecord{Author: Identity{Workspace: workspace}}
		var err error
		u.Channel, err = scanChannel(r, &u.Author.Session, &u.Author.User, &u.Author.Team, &u.Author.Attrs, &u.Count)
		return u, err
	})
}

func (s *sqliteStore) CloseChannel(ctx context.Context, workspace, channel string, at time.Time, audit AuditEvent) error {
	return s.tx(ctx, func(tx *sql.Tx) error {
		if err := liveChannel(ctx, tx, workspace, channel); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE channels SET closed=? WHERE id=?`, millis(at), channel); err != nil {
			return err
		}
		return insertAudit(ctx, tx, audit)
	})
}

func (s *sqliteStore) Seal(ctx context.Context, workspace, channel string, g Segment) error {
	return s.tx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `UPDATE channels SET sealed=1 WHERE id=? AND workspace=? AND closed>0 AND sealed=0`, channel, workspace)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil || n == 0 {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO segments (channel, body, count) VALUES (?,?,?)`, channel, g.Body, g.Count); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `DELETE FROM messages WHERE channel=?`, channel)
		return err
	})
}

func (s *sqliteStore) Segment(ctx context.Context, workspace, channel string) (Segment, error) {
	var g Segment
	err := s.db.QueryRowContext(ctx, `SELECT s.body, s.count FROM segments s JOIN channels c ON c.id=s.channel WHERE c.workspace=? AND c.id=?`, workspace, channel).Scan(&g.Body, &g.Count)
	return g, err
}

func (s *sqliteStore) Erase(ctx context.Context, workspace, channel string, audit AuditEvent) error {
	return s.tx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `DELETE FROM channels WHERE id=? AND workspace=? AND closed>0`, channel, workspace)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil || n == 0 {
			return err
		}
		for _, table := range []string{"messages", "segments", "members"} {
			if _, err := tx.ExecContext(ctx, `DELETE FROM `+table+` WHERE channel=?`, channel); err != nil {
				return err
			}
		}
		return insertAudit(ctx, tx, audit)
	})
}
