package coordination

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

const presenceTTL = 30 * time.Minute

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

type Options struct {
	Path          string
	Policy        Policy
	Sealer        Sealer
	Audit         Audit
	Feed          Feed
	Uplink        Uplink
	Screener      Screener
	CanAnnounce   func(ctx context.Context, who Identity) bool
	HotAfterClose time.Duration
	Clock         func() time.Time
}

type Service struct {
	db   *sql.DB
	opts Options
}

func Open(opts Options) (*Service, error) {
	if opts.Policy == nil || opts.Sealer == nil {
		return nil, fmt.Errorf("%w: policy and sealer are required", ErrBadInput)
	}
	if opts.Clock == nil {
		opts.Clock = time.Now
	}
	if opts.Screener == nil {
		opts.Screener = &PatternScreener{}
	}
	db, err := sql.Open("sqlite", "file:"+opts.Path+"?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, err
	}
	s := &Service{db: db, opts: opts}
	if err := s.sealDue(context.Background()); err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Service) Close() error { return s.db.Close() }

func (s *Service) now() time.Time { return s.opts.Clock() }

func (s *Service) reach(ctx context.Context, who Identity) (Reach, error) {
	r, err := s.opts.Policy.Reach(ctx, who)
	if err != nil {
		return ReachOff, err
	}
	if r == ReachOff {
		return ReachOff, ErrDisabled
	}
	if _, ok := reachRank[r]; !ok {
		return ReachOff, fmt.Errorf("%w: policy returned reach %q", ErrBadInput, r)
	}
	return r, nil
}

func visible(r Reach, viewer Identity, workspace, user, team string) bool {
	if viewer.Workspace != workspace {
		return false
	}
	switch r {
	case ReachWorkspace:
		return true
	case ReachTeam:
		return viewer.User == user || (viewer.Team != "" && viewer.Team == team)
	case ReachOwn:
		return viewer.User == user
	}
	return false
}

func (s *Service) record(ctx context.Context, who Identity, action, target string) error {
	at := s.now()
	if _, err := s.db.ExecContext(ctx, `INSERT INTO audit (at, workspace, actor, action, target) VALUES (?,?,?,?,?)`,
		at.UnixMilli(), who.Workspace, who.User+"/"+who.Session, action, target); err != nil {
		return err
	}
	if s.opts.Audit != nil {
		return s.opts.Audit.Record(ctx, AuditEvent{At: at, Actor: who, Action: action, Target: target})
	}
	return nil
}

func (s *Service) touch(ctx context.Context, who Identity) error {
	if _, err := s.db.ExecContext(ctx, `INSERT INTO presence (workspace, session, user, team, client, seen) VALUES (?,?,?,?,?,?)
		ON CONFLICT (workspace, session) DO UPDATE SET user=excluded.user, team=excluded.team, client=excluded.client, seen=excluded.seen`,
		who.Workspace, who.Session, who.User, who.Team, who.Client, s.now().UnixMilli()); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, `INSERT OR IGNORE INTO members (channel, session, user, last_read)
		SELECT c.id, ?, ?, COALESCE((SELECT MAX(m.id) FROM messages m WHERE m.channel=c.id), 0)
		FROM channels c WHERE c.workspace=? AND c.kind=? AND c.closed=0`, who.Session, who.User, who.Workspace, string(KindAnnouncement))
	return err
}

func (s *Service) publish(ctx context.Context, e Event) []string {
	if s.opts.Uplink == nil {
		return nil
	}
	if err := s.opts.Uplink.Publish(ctx, []Event{e}); err != nil {
		return []string{"hosted sync did not accept this update: " + err.Error()}
	}
	return nil
}

func (s *Service) SessionList(ctx context.Context, who Identity, resource string) ([]Session, error) {
	r, err := s.reach(ctx, who)
	if err != nil {
		return nil, err
	}
	key := ""
	if resource != "" {
		if key, err = ResourceKey(resource); err != nil {
			return nil, err
		}
	}
	if err := s.touch(ctx, who); err != nil {
		return nil, err
	}
	now := s.now().UnixMilli()
	rows, err := s.db.QueryContext(ctx, `SELECT session, user, team, client, seen FROM presence
		WHERE workspace=? AND seen>? ORDER BY seen DESC, session`, who.Workspace, now-presenceTTL.Milliseconds())
	if err != nil {
		return nil, err
	}
	var out []Session
	for rows.Next() {
		var x Session
		var team string
		var seen int64
		if err := rows.Scan(&x.Session, &x.User, &team, &x.Client, &seen); err != nil {
			rows.Close()
			return nil, err
		}
		x.Team, x.Seen, x.Self = team, time.UnixMilli(seen), x.Session == who.Session
		if visible(r, who, who.Workspace, x.User, team) {
			out = append(out, x)
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()
	kept := out[:0]
	for _, x := range out {
		cr, err := s.db.QueryContext(ctx, `SELECT resource FROM claims WHERE workspace=? AND session=? AND expires>? ORDER BY resource`,
			who.Workspace, x.Session, now)
		if err != nil {
			return nil, err
		}
		for cr.Next() {
			var res string
			if err := cr.Scan(&res); err != nil {
				cr.Close()
				return nil, err
			}
			x.Resource = append(x.Resource, res)
		}
		cr.Close()
		if key == "" || contains(x.Resource, key) {
			kept = append(kept, x)
		}
	}
	return kept, nil
}

func contains(xs []string, v string) bool {
	for _, x := range xs {
		if x == v {
			return true
		}
	}
	return false
}

func (s *Service) Claim(ctx context.Context, who Identity, resource, note string, ttl time.Duration) (Claim, []string, error) {
	r, err := s.reach(ctx, who)
	if err != nil {
		return Claim{}, nil, err
	}
	key, err := ResourceKey(resource)
	if err != nil {
		return Claim{}, nil, err
	}
	if err := s.screen(ctx, who, KindResource, r, r != ReachWorkspace, note); err != nil {
		return Claim{}, nil, err
	}
	if ttl <= 0 {
		ttl = DefaultClaimTTL
	}
	if ttl > MaxClaimTTL {
		return Claim{}, nil, fmt.Errorf("%w: claim lifetime exceeds %s", ErrBadInput, MaxClaimTTL)
	}
	if err := s.touch(ctx, who); err != nil {
		return Claim{}, nil, err
	}
	now := s.now()
	expires := now.Add(ttl)
	if _, err := s.db.ExecContext(ctx, `DELETE FROM claims WHERE expires<=?`, now.UnixMilli()); err != nil {
		return Claim{}, nil, err
	}
	if _, err := s.db.ExecContext(ctx, `INSERT INTO claims (workspace, resource, session, user, team, note, expires) VALUES (?,?,?,?,?,?,?)
		ON CONFLICT (workspace, resource, session) DO UPDATE SET note=excluded.note, expires=excluded.expires`,
		who.Workspace, key, who.Session, who.User, who.Team, note, expires.UnixMilli()); err != nil {
		return Claim{}, nil, err
	}
	if err := s.record(ctx, who, "claim", key); err != nil {
		return Claim{}, nil, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT session, user, team, note FROM claims WHERE workspace=? AND resource=? AND session<>? AND expires>?`,
		who.Workspace, key, who.Session, now.UnixMilli())
	if err != nil {
		return Claim{}, nil, err
	}
	type peer struct{ session, user, team, note string }
	var peers []peer
	for rows.Next() {
		var p peer
		if err := rows.Scan(&p.session, &p.user, &p.team, &p.note); err != nil {
			rows.Close()
			return Claim{}, nil, err
		}
		if visible(r, who, who.Workspace, p.user, p.team) {
			peers = append(peers, p)
		}
	}
	rows.Close()
	var notes []string
	for _, p := range peers {
		res, err := s.db.ExecContext(ctx, `INSERT OR IGNORE INTO notes (workspace, session, peer, resource) VALUES (?,?,?,?)`,
			who.Workspace, who.Session, p.session, key)
		if err != nil {
			return Claim{}, nil, err
		}
		if n, _ := res.RowsAffected(); n > 0 {
			msg := fmt.Sprintf("session %s already holds %s", p.session, key)
			if p.note != "" {
				msg += " (" + p.note + ")"
			}
			notes = append(notes, msg)
		}
	}
	notes = append(notes, s.publish(ctx, Event{Kind: "claim", Workspace: who.Workspace, User: who.User, Team: who.Team,
		Session: who.Session, Client: who.Client, Resource: key, Name: strings.TrimSpace(resource), At: now, Expires: expires})...)
	return Claim{Resource: key, Session: who.Session, User: who.User, Note: note, Expires: expires}, notes, nil
}

func (s *Service) Release(ctx context.Context, who Identity, resource string) ([]string, error) {
	if _, err := s.reach(ctx, who); err != nil {
		return nil, err
	}
	key, err := ResourceKey(resource)
	if err != nil {
		return nil, err
	}
	res, err := s.db.ExecContext(ctx, `DELETE FROM claims WHERE workspace=? AND resource=? AND session=?`, who.Workspace, key, who.Session)
	if err != nil {
		return nil, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return nil, fmt.Errorf("%w: this session holds no claim on %s", ErrNotFound, key)
	}
	if err := s.record(ctx, who, "release", key); err != nil {
		return nil, err
	}
	return s.publish(ctx, Event{Kind: "release", Workspace: who.Workspace, User: who.User, Team: who.Team,
		Session: who.Session, Client: who.Client, Resource: key, Name: strings.TrimSpace(resource), At: s.now()}), nil
}

type channelRow struct {
	Channel
	workspace, ownerUser, ownerTeam, allowed string
	sealed                                   bool
}

func (s *Service) loadChannel(ctx context.Context, id string) (channelRow, error) {
	var c channelRow
	var created, closed, sealed int64
	var kind, reach string
	err := s.db.QueryRowContext(ctx, `SELECT id, workspace, kind, resource, name, reach, owner_user, owner_team, allowed, created, closed, sealed
		FROM channels WHERE id=?`, id).Scan(&c.ID, &c.workspace, &kind, &c.Resource, &c.Name, &reach, &c.ownerUser, &c.ownerTeam, &c.allowed, &created, &closed, &sealed)
	if errors.Is(err, sql.ErrNoRows) {
		return c, fmt.Errorf("%w: channel %s", ErrNotFound, id)
	}
	if err != nil {
		return c, err
	}
	c.Kind, c.Reach, c.Owner = Kind(kind), Reach(reach), c.ownerUser
	c.Created, c.Closed, c.sealed = time.UnixMilli(created), closed > 0, sealed > 0
	return c, nil
}

func channelID(parts ...string) string {
	h := sha256.Sum256([]byte(strings.Join(parts, "\x00")))
	return hex.EncodeToString(h[:12])
}

func (s *Service) OpenChannel(ctx context.Context, who Identity, kind Kind, resource, name, peer string) (Channel, error) {
	r, err := s.reach(ctx, who)
	if err != nil {
		return Channel{}, err
	}
	var key, allowed, id string
	switch kind {
	case KindResource, KindTask:
		if key, err = ResourceKey(resource); err != nil {
			return Channel{}, err
		}
		id = channelID(who.Workspace, string(kind), key, string(r), scopeOwner(r, who))
	case KindTeam:
		if who.Team == "" || name == "" {
			return Channel{}, fmt.Errorf("%w: a team channel needs a team and a name", ErrBadInput)
		}
		id = channelID(who.Workspace, string(kind), who.Team, name)
		r = r.narrower(ReachTeam)
	case KindAnnouncement:
		id = channelID(who.Workspace, string(kind))
		r = ReachWorkspace
	case KindDirect:
		if peer == "" || peer == who.Session {
			return Channel{}, fmt.Errorf("%w: a direct channel needs another session", ErrBadInput)
		}
		pair := []string{who.Session, peer}
		sort.Strings(pair)
		allowed = strings.Join(pair, ",")
		id = channelID(who.Workspace, string(kind), allowed)
	default:
		return Channel{}, fmt.Errorf("%w: unknown channel kind %q", ErrBadInput, kind)
	}
	if err := s.touch(ctx, who); err != nil {
		return Channel{}, err
	}
	if _, err := s.db.ExecContext(ctx, `INSERT OR IGNORE INTO channels (id, workspace, kind, resource, name, reach, owner_user, owner_team, allowed, created)
		VALUES (?,?,?,?,?,?,?,?,?,?)`, id, who.Workspace, string(kind), key, name, string(r), who.User, who.Team, allowed, s.now().UnixMilli()); err != nil {
		return Channel{}, err
	}
	c, err := s.loadChannel(ctx, id)
	if err != nil {
		return Channel{}, err
	}
	if c.Closed {
		return Channel{}, ErrClosed
	}
	if err := s.join(ctx, who, c, r); err != nil {
		return Channel{}, err
	}
	if kind == KindAnnouncement {
		if _, err := s.db.ExecContext(ctx, `INSERT OR IGNORE INTO members (channel, session, user)
			SELECT ?, session, user FROM presence WHERE workspace=? AND seen>?`, id, who.Workspace, s.now().Add(-presenceTTL).UnixMilli()); err != nil {
			return Channel{}, err
		}
	}
	if err := s.record(ctx, who, "open_channel", id); err != nil {
		return Channel{}, err
	}
	return c.Channel, nil
}

func scopeOwner(r Reach, who Identity) string {
	switch r {
	case ReachOwn:
		return who.User
	case ReachTeam:
		return who.Team
	}
	return ""
}

func (s *Service) join(ctx context.Context, who Identity, c channelRow, viewer Reach) error {
	if c.workspace != who.Workspace {
		return ErrNotVisible
	}
	switch {
	case c.Kind == KindAnnouncement:
	case c.Kind == KindDirect:
		if !contains(strings.Split(c.allowed, ","), who.Session) {
			return ErrNotVisible
		}
	case !visible(viewer.narrower(c.Reach), who, c.workspace, c.ownerUser, c.ownerTeam):
		return ErrNotVisible
	}
	_, err := s.db.ExecContext(ctx, `INSERT OR IGNORE INTO members (channel, session, user) VALUES (?,?,?)`, c.ID, who.Session, who.User)
	return err
}

func (s *Service) JoinChannel(ctx context.Context, who Identity, id string) (Channel, error) {
	r, err := s.reach(ctx, who)
	if err != nil {
		return Channel{}, err
	}
	c, err := s.loadChannel(ctx, id)
	if err != nil {
		return Channel{}, err
	}
	if err := s.join(ctx, who, c, r); err != nil {
		return Channel{}, err
	}
	if err := s.touch(ctx, who); err != nil {
		return Channel{}, err
	}
	if err := s.record(ctx, who, "join_channel", id); err != nil {
		return Channel{}, err
	}
	return c.Channel, nil
}

func (s *Service) ListChannels(ctx context.Context, who Identity) ([]Channel, error) {
	r, err := s.reach(ctx, who)
	if err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT id FROM channels WHERE workspace=? AND closed=0 ORDER BY created, id`, who.Workspace)
	if err != nil {
		return nil, err
	}
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, err
		}
		ids = append(ids, id)
	}
	rows.Close()
	unread, err := s.unreadMap(ctx, who)
	if err != nil {
		return nil, err
	}
	var out []Channel
	for _, id := range ids {
		c, err := s.loadChannel(ctx, id)
		if err != nil {
			return nil, err
		}
		member, err := s.isMember(ctx, id, who)
		if err != nil {
			return nil, err
		}
		ok := member
		if !ok && c.Kind == KindAnnouncement {
			ok = true
		} else if !ok && c.Kind != KindDirect {
			ok = visible(r.narrower(c.Reach), who, c.workspace, c.ownerUser, c.ownerTeam)
		}
		if ok {
			c.Unread = unread[id]
			out = append(out, c.Channel)
		}
	}
	return out, nil
}

func (s *Service) isMember(ctx context.Context, channel string, who Identity) (bool, error) {
	var n int
	err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM members WHERE channel=? AND session=?`, channel, who.Session).Scan(&n)
	return n > 0, err
}

func (s *Service) member(ctx context.Context, who Identity, id string) (channelRow, error) {
	if _, err := s.reach(ctx, who); err != nil {
		return channelRow{}, err
	}
	c, err := s.loadChannel(ctx, id)
	if err != nil {
		return c, err
	}
	if c.workspace != who.Workspace {
		return c, ErrNotVisible
	}
	ok, err := s.isMember(ctx, id, who)
	if err != nil {
		return c, err
	}
	if !ok {
		return c, ErrNotMember
	}
	return c, nil
}

func (s *Service) Send(ctx context.Context, who Identity, id string, kind MessageKind, body string) (int64, error) {
	if !messageKinds[kind] {
		return 0, fmt.Errorf("%w: %q", ErrBadKind, kind)
	}
	if strings.TrimSpace(body) == "" {
		return 0, fmt.Errorf("%w: message body is empty", ErrBadInput)
	}
	if len(body) > MaxBodyBytes {
		return 0, ErrBodyTooLong
	}
	c, err := s.member(ctx, who, id)
	if err != nil {
		return 0, err
	}
	if c.Closed {
		return 0, ErrClosed
	}
	if c.Kind == KindAnnouncement {
		r, err := s.reach(ctx, who)
		if err != nil {
			return 0, err
		}
		allowed := r == ReachWorkspace
		if s.opts.CanAnnounce != nil {
			allowed = s.opts.CanAnnounce(ctx, who)
		}
		if !allowed {
			return 0, ErrNotAllowed
		}
	}
	if err := s.screen(ctx, who, c.Kind, c.Reach, isPrivate(c), body); err != nil {
		return 0, err
	}
	var n int
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM messages WHERE channel=?`, id).Scan(&n); err != nil {
		return 0, err
	}
	if n >= MaxChannelMsgs {
		return 0, ErrChannelFull
	}
	sealed, err := s.opts.Sealer.Seal(id, []byte(body))
	if err != nil {
		return 0, err
	}
	res, err := s.db.ExecContext(ctx, `INSERT INTO messages (channel, session, user, kind, body, at) VALUES (?,?,?,?,?,?)`,
		id, who.Session, who.User, string(kind), sealed, s.now().UnixMilli())
	if err != nil {
		return 0, err
	}
	if err := s.touch(ctx, who); err != nil {
		return 0, err
	}
	mid, _ := res.LastInsertId()
	if err := s.record(ctx, who, "send", id); err != nil {
		return 0, err
	}
	return mid, nil
}

func (s *Service) Read(ctx context.Context, who Identity, id string, all bool) ([]Message, error) {
	c, err := s.member(ctx, who, id)
	if err != nil {
		return nil, err
	}
	if c.sealed {
		return s.readSegment(ctx, c)
	}
	var last int64
	if err := s.db.QueryRowContext(ctx, `SELECT last_read FROM members WHERE channel=? AND session=?`, id, who.Session).Scan(&last); err != nil {
		return nil, err
	}
	if all || c.Closed {
		last = 0
	}
	rows, err := s.db.QueryContext(ctx, `SELECT id, session, user, kind, body, at FROM messages WHERE channel=? AND id>? ORDER BY id LIMIT ?`,
		id, last, PageSize)
	if err != nil {
		return nil, err
	}
	var out []Message
	var raw [][]byte
	for rows.Next() {
		var m Message
		var kind string
		var at int64
		var body []byte
		if err := rows.Scan(&m.ID, &m.Session, &m.User, &kind, &body, &at); err != nil {
			rows.Close()
			return nil, err
		}
		m.Channel, m.Kind, m.At = id, MessageKind(kind), time.UnixMilli(at)
		out = append(out, m)
		raw = append(raw, body)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()
	for i := range out {
		plain, err := s.opts.Sealer.Open(id, raw[i])
		if err != nil {
			return nil, fmt.Errorf("open message %d: %w", out[i].ID, err)
		}
		out[i].Body = string(plain)
	}
	if len(out) > 0 && !all && !c.Closed {
		if _, err := s.db.ExecContext(ctx, `UPDATE members SET last_read=? WHERE channel=? AND session=?`, out[len(out)-1].ID, id, who.Session); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (s *Service) unreadMap(ctx context.Context, who Identity) (map[string]int, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT m.channel, COUNT(x.id) FROM members m
		JOIN channels c ON c.id=m.channel AND c.closed=0
		JOIN messages x ON x.channel=m.channel AND x.id>m.last_read AND x.session<>m.session
		WHERE m.session=? AND c.workspace=? GROUP BY m.channel ORDER BY m.channel`, who.Session, who.Workspace)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]int{}
	for rows.Next() {
		var ch string
		var n int
		if err := rows.Scan(&ch, &n); err != nil {
			return nil, err
		}
		out[ch] = n
	}
	return out, rows.Err()
}

func (s *Service) Unread(ctx context.Context, who Identity) ([]Unread, error) {
	m, err := s.unreadMap(ctx, who)
	if err != nil {
		return nil, err
	}
	out := make([]Unread, 0, len(m))
	for ch, n := range m {
		out = append(out, Unread{Channel: ch, Count: n})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Channel < out[j].Channel })
	return out, nil
}

type CloseInput struct {
	Decisions  []string
	Handoffs   []string
	Unanswered []string
}

func (s *Service) CloseChannel(ctx context.Context, who Identity, id string, in CloseInput) error {
	c, err := s.member(ctx, who, id)
	if err != nil {
		return err
	}
	if c.Closed {
		return ErrClosed
	}
	texts := append(append(append([]string{}, in.Decisions...), in.Handoffs...), in.Unanswered...)
	if err := s.screen(ctx, who, c.Kind, c.Reach, isPrivate(c), texts...); err != nil {
		return err
	}
	var claims []string
	rows, err := s.db.QueryContext(ctx, `SELECT DISTINCT resource FROM claims WHERE workspace=? AND session IN (SELECT session FROM members WHERE channel=?) ORDER BY resource`, who.Workspace, id)
	if err != nil {
		return err
	}
	for rows.Next() {
		var r string
		if err := rows.Scan(&r); err != nil {
			rows.Close()
			return err
		}
		claims = append(claims, r)
	}
	rows.Close()
	if s.opts.Feed != nil {
		sum := Summary{Channel: id, Kind: c.Kind, Resource: c.Resource, Reach: c.Reach, Workspace: c.workspace,
			Decisions: in.Decisions, Handoffs: in.Handoffs, Unanswered: in.Unanswered, Claims: claims}
		if err := s.opts.Feed.Promote(ctx, sum); err != nil {
			return fmt.Errorf("promote summary: %w", err)
		}
	}
	if _, err := s.db.ExecContext(ctx, `UPDATE channels SET closed=? WHERE id=?`, s.now().UnixMilli(), id); err != nil {
		return err
	}
	if err := s.record(ctx, who, "close_channel", id); err != nil {
		return err
	}
	return s.sealDue(ctx)
}

type segmentEntry struct {
	ID      int64       `json:"id"`
	Session string      `json:"s"`
	User    string      `json:"u"`
	Kind    MessageKind `json:"k"`
	Body    string      `json:"b"`
	At      int64       `json:"t"`
}

func (s *Service) sealDue(ctx context.Context) error {
	cutoff := s.now().Add(-s.opts.HotAfterClose).UnixMilli()
	rows, err := s.db.QueryContext(ctx, `SELECT id FROM channels WHERE closed>0 AND closed<=? AND sealed=0 ORDER BY id`, cutoff)
	if err != nil {
		return err
	}
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return err
		}
		ids = append(ids, id)
	}
	rows.Close()
	for _, id := range ids {
		if err := s.seal(ctx, id); err != nil {
			return fmt.Errorf("seal channel %s: %w", id, err)
		}
	}
	return nil
}

func (s *Service) seal(ctx context.Context, id string) error {
	rows, err := s.db.QueryContext(ctx, `SELECT id, session, user, kind, body, at FROM messages WHERE channel=? ORDER BY id`, id)
	if err != nil {
		return err
	}
	var entries []segmentEntry
	var raw [][]byte
	for rows.Next() {
		var e segmentEntry
		var kind string
		var body []byte
		if err := rows.Scan(&e.ID, &e.Session, &e.User, &kind, &body, &e.At); err != nil {
			rows.Close()
			return err
		}
		e.Kind = MessageKind(kind)
		entries = append(entries, e)
		raw = append(raw, body)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()
	for i := range entries {
		plain, err := s.opts.Sealer.Open(id, raw[i])
		if err != nil {
			return err
		}
		entries[i].Body = string(plain)
	}
	encoded, err := json.Marshal(entries)
	if err != nil {
		return err
	}
	var packed bytes.Buffer
	zw := gzip.NewWriter(&packed)
	if _, err := zw.Write(encoded); err != nil {
		return err
	}
	if err := zw.Close(); err != nil {
		return err
	}
	sealed, err := s.opts.Sealer.Seal(id, packed.Bytes())
	if err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `INSERT OR REPLACE INTO segments (channel, body, count) VALUES (?,?,?)`, id, sealed, len(entries)); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM messages WHERE channel=?`, id); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE channels SET sealed=1 WHERE id=?`, id); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Service) readSegment(ctx context.Context, c channelRow) ([]Message, error) {
	var sealed []byte
	if err := s.db.QueryRowContext(ctx, `SELECT body FROM segments WHERE channel=?`, c.ID).Scan(&sealed); err != nil {
		return nil, err
	}
	packed, err := s.opts.Sealer.Open(c.ID, sealed)
	if err != nil {
		return nil, err
	}
	zr, err := gzip.NewReader(bytes.NewReader(packed))
	if err != nil {
		return nil, err
	}
	encoded, err := io.ReadAll(zr)
	if err != nil {
		return nil, err
	}
	var entries []segmentEntry
	if err := json.Unmarshal(encoded, &entries); err != nil {
		return nil, err
	}
	out := make([]Message, 0, len(entries))
	for _, e := range entries {
		out = append(out, Message{ID: e.ID, Channel: c.ID, Session: e.Session, User: e.User, Kind: e.Kind, Body: e.Body, At: time.UnixMilli(e.At)})
	}
	return out, nil
}

func (s *Service) Erase(ctx context.Context, who Identity, id string) error {
	c, err := s.member(ctx, who, id)
	if err != nil {
		return err
	}
	if !c.Closed {
		return fmt.Errorf("%w: only a closed channel can be erased", ErrBadInput)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, q := range []string{`DELETE FROM messages WHERE channel=?`, `DELETE FROM segments WHERE channel=?`, `DELETE FROM members WHERE channel=?`, `DELETE FROM channels WHERE id=?`} {
		if _, err := tx.ExecContext(ctx, q, id); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	return s.record(ctx, who, "erase_channel", id)
}

func (s *Service) AuditCount(ctx context.Context, workspace string) (int, error) {
	var n int
	err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM audit WHERE workspace=?`, workspace).Scan(&n)
	return n, err
}
