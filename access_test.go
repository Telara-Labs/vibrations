package coordination

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func (s *Service) loadChannel(ctx context.Context, id string) (Channel, error) {
	c, err := s.store.Channel(ctx, "w1", id)
	return c.view(), err
}

type accessFunc func(viewer, author Identity) (bool, error)

func (f accessFunc) Visible(_ context.Context, viewer Identity, authors []Identity) ([]bool, error) {
	out := make([]bool, len(authors))
	for i, a := range authors {
		ok, err := f(viewer, a)
		if err != nil {
			return nil, err
		}
		out[i] = ok
	}
	return out, nil
}

func refusedEverywhere(t *testing.T, svc *Service, w Identity, id string, want error) {
	t.Helper()
	ctx := context.Background()
	if msgs, err := svc.Read(ctx, w, id, true); !errors.Is(err, want) || len(msgs) != 0 {
		t.Errorf("read = %v, %v; want %v", msgs, err, want)
	}
	if _, err := svc.Send(ctx, w, id, MsgNote, "hello"); !errors.Is(err, want) {
		t.Errorf("send error = %v; want %v", err, want)
	}
	if _, err := svc.JoinChannel(ctx, w, id); !errors.Is(err, want) {
		t.Errorf("join error = %v; want %v", err, want)
	}
	if err := svc.CloseChannel(ctx, w, id, CloseInput{}); !errors.Is(err, want) {
		t.Errorf("close error = %v; want %v", err, want)
	}
	if u, _ := svc.Unread(ctx, w); len(u) != 0 {
		t.Errorf("unread = %v", u)
	}
	if l, _ := svc.ListChannels(ctx, w); len(l) != 0 {
		t.Errorf("channels = %v", l)
	}
}

func TestRemovedTeamMemberStopsReadingAtOnce(t *testing.T) {
	f := newFixture(t, FixedPolicy{Level: ReachTeam}, nil)
	ctx := context.Background()
	a, b := who("u1", "red", "a"), who("u2", "red", "b")
	ch := chk[Channel](t)(f.svc.OpenChannel(ctx, a, KindTeam, "", "release", ""))
	chk[Channel](t)(f.svc.JoinChannel(ctx, b, ch.ID))
	chk[int64](t)(f.svc.Send(ctx, a, ch.ID, MsgNote, "before"))
	if msgs := chk[[]Message](t)(f.svc.Read(ctx, b, ch.ID, false)); len(msgs) != 1 {
		t.Fatalf("member read %v", msgs)
	}
	chk[int64](t)(f.svc.Send(ctx, a, ch.ID, MsgNote, "after"))
	b.Team = "blue"
	refusedEverywhere(t, f.svc, b, ch.ID, ErrNotVisible)
	b.Team = ""
	refusedEverywhere(t, f.svc, b, ch.ID, ErrNotVisible)
}

func TestNarrowedOrDisabledPolicyStopsReadingAtOnce(t *testing.T) {
	levels := map[string]Reach{"u1": ReachWorkspace, "u2": ReachWorkspace}
	f := newFixture(t, reachByUser(levels), nil)
	ctx := context.Background()
	a, b := who("u1", "", "a"), who("u2", "", "b")
	ch := chk[Channel](t)(f.svc.OpenChannel(ctx, a, KindResource, "x", "", ""))
	chk[Channel](t)(f.svc.JoinChannel(ctx, b, ch.ID))
	chk[int64](t)(f.svc.Send(ctx, a, ch.ID, MsgNote, "secret plan"))
	levels["u2"] = ReachOwn
	refusedEverywhere(t, f.svc, b, ch.ID, ErrNotVisible)
	levels["u2"] = ReachOff
	refusedEverywhere(t, f.svc, b, ch.ID, ErrDisabled)
}

func TestMessagesOutsideTheReadersReachAreWithheldAndCounted(t *testing.T) {
	levels := map[string]Reach{"u1": ReachWorkspace, "u2": ReachTeam, "u3": ReachWorkspace}
	f := newFixture(t, reachByUser(levels), nil)
	ctx := context.Background()
	owner, mate, far := who("u1", "red", "a"), who("u2", "red", "b"), who("u3", "blue", "c")
	ch := chk[Channel](t)(f.svc.OpenChannel(ctx, owner, KindResource, "x", "", ""))
	chk[Channel](t)(f.svc.JoinChannel(ctx, mate, ch.ID))
	chk[Channel](t)(f.svc.JoinChannel(ctx, far, ch.ID))
	chk[int64](t)(f.svc.Send(ctx, owner, ch.ID, MsgNote, "from red"))
	chk[int64](t)(f.svc.Send(ctx, far, ch.ID, MsgNote, "from blue"))
	if u := chk[[]Unread](t)(f.svc.Unread(ctx, mate)); len(u) != 1 || u[0].Count != 1 {
		t.Errorf("unread counts a message outside reach: %v", u)
	}
	page := chk[Page](t)(f.svc.ReadPage(ctx, mate, ch.ID, false, 0))
	if len(page.Messages) != 1 || page.Messages[0].Body != "from red" || page.Withheld != 1 || page.Notice != MessageNotice {
		t.Errorf("page = %+v", page)
	}
	noerr(t, f.svc.CloseChannel(ctx, owner, ch.ID, CloseInput{}))
	page = chk[Page](t)(f.svc.ReadPage(ctx, mate, ch.ID, true, 0))
	if len(page.Messages) != 1 || page.Withheld != 1 {
		t.Errorf("sealed page = %+v", page)
	}
}

func TestOtherWorkspaceReachesNothing(t *testing.T) {
	f := newFixture(t, FixedPolicy{Level: ReachWorkspace}, nil)
	ctx := context.Background()
	a := who("u1", "red", "a")
	stranger := Identity{Workspace: "w2", User: "u1", Team: "red", Session: "a"}
	{
		_, _, err := f.svc.Claim(ctx, a, "x", "", 0)
		noerr(t, err)
	}
	ch := chk[Channel](t)(f.svc.OpenChannel(ctx, a, KindResource, "x", "", ""))
	chk[int64](t)(f.svc.Send(ctx, a, ch.ID, MsgNote, "private"))
	refusedEverywhere(t, f.svc, stranger, ch.ID, ErrNotVisible)
	if l := chk[[]Session](t)(f.svc.SessionList(ctx, stranger, "")); len(l) != 1 || !l[0].Self {
		t.Errorf("sessions = %v", l)
	}
	_, notes, err := f.svc.Claim(ctx, stranger, "x", "", 0)
	if err != nil || len(notes) != 0 {
		t.Errorf("claim notes = %v, %v", notes, err)
	}
	noerr(t, f.svc.CloseChannel(ctx, a, ch.ID, CloseInput{}))
	if _, err := f.svc.Read(ctx, stranger, ch.ID, true); !errors.Is(err, ErrNotVisible) {
		t.Errorf("sealed read error = %v", err)
	}
	if err := f.svc.Erase(ctx, stranger, ch.ID); !errors.Is(err, ErrNotVisible) {
		t.Errorf("erase error = %v", err)
	}
}

func TestHostAccessDecidesEveryReadAndFailsClosed(t *testing.T) {
	granted, broken := true, error(nil)
	f := newFixture(t, FixedPolicy{Level: ReachWorkspace}, func(o *Options) {
		o.Access = accessFunc(func(v, a Identity) (bool, error) {
			return v.Session == a.Session || (granted && v.Attrs == a.Attrs), broken
		})
	})
	ctx := context.Background()
	a, b := who("u1", "", "a"), who("u2", "", "b")
	a.Attrs, b.Attrs = "scope-1", "scope-1"
	chk[[]Session](t)(f.svc.SessionList(ctx, b, ""))
	ann := chk[Channel](t)(f.svc.OpenChannel(ctx, a, KindAnnouncement, "", "", ""))
	chk[int64](t)(f.svc.Send(ctx, a, ann.ID, MsgNote, "notice"))
	if msgs := chk[[]Message](t)(f.svc.Read(ctx, b, ann.ID, true)); len(msgs) != 1 {
		t.Fatalf("granted read = %v", msgs)
	}
	granted = false
	refusedEverywhere(t, f.svc, b, ann.ID, ErrNotVisible)
	granted, broken = true, errors.New("directory unavailable")
	if msgs, err := f.svc.Read(ctx, b, ann.ID, true); err == nil || len(msgs) != 0 {
		t.Errorf("read during an access failure = %v, %v", msgs, err)
	}
}

func TestDirectMessageReachesThePeerWithoutTheChannelID(t *testing.T) {
	f := newFixture(t, FixedPolicy{Level: ReachOwn}, nil)
	ctx := context.Background()
	a, b, c := who("u1", "", "a"), who("u1", "", "b"), who("u2", "", "c")
	for _, w := range []Identity{b, c} {
		chk[[]Session](t)(f.svc.SessionList(ctx, w, ""))
	}
	ch := chk[Channel](t)(f.svc.OpenChannel(ctx, a, KindDirect, "", "", "b"))
	chk[int64](t)(f.svc.Send(ctx, a, ch.ID, MsgQuestion, "are you on the migration?"))
	if u := chk[[]Unread](t)(f.svc.Unread(ctx, b)); len(u) != 1 || u[0].Channel != ch.ID {
		t.Fatalf("peer unread = %v", u)
	}
	if _, err := f.svc.OpenChannel(ctx, a, KindDirect, "", "", "c"); !errors.Is(err, ErrNotVisible) {
		t.Errorf("direct channel outside reach error = %v", err)
	}
}

func TestClaimHolderIsEnrolledInTheResourceChannel(t *testing.T) {
	f := newFixture(t, FixedPolicy{Level: ReachOwn}, nil)
	ctx := context.Background()
	a, b, c := who("u1", "", "a"), who("u1", "", "b"), who("u1", "", "c")
	claim := func(w Identity) []string {
		_, notes, err := f.svc.Claim(ctx, w, "TENG-1", "", 0)
		noerr(t, err)
		return notes
	}
	claim(a)
	ch := chk[Channel](t)(f.svc.OpenChannel(ctx, b, KindResource, "teng-1", "", ""))
	chk[int64](t)(f.svc.Send(ctx, b, ch.ID, MsgQuestion, "who has this?"))
	if u := chk[[]Unread](t)(f.svc.Unread(ctx, a)); len(u) != 1 {
		t.Errorf("claim holder unread = %v", u)
	}
	if notes := strings.Join(claim(c), "\n"); !strings.Contains(notes, "session a already holds") || !strings.Contains(notes, "channel "+ch.ID+" is open") {
		t.Errorf("new claimant notes = %q", notes)
	}
}

func TestClosedChannelDoesNotBlockANewOne(t *testing.T) {
	f := newFixture(t, FixedPolicy{Level: ReachOwn}, nil)
	ctx := context.Background()
	a := who("u1", "", "a")
	first := chk[Channel](t)(f.svc.OpenChannel(ctx, a, KindResource, "x", "", ""))
	noerr(t, f.svc.CloseChannel(ctx, a, first.ID, CloseInput{}))
	second := chk[Channel](t)(f.svc.OpenChannel(ctx, a, KindResource, "x", "", ""))
	if second.ID == first.ID || second.Closed {
		t.Fatalf("reopened channel = %+v", second)
	}
}

func TestReadPagesThroughEveryMessage(t *testing.T) {
	f := newFixture(t, FixedPolicy{Level: ReachOwn}, nil)
	ctx := context.Background()
	a, b := who("u1", "", "a"), who("u1", "", "b")
	ch := chk[Channel](t)(f.svc.OpenChannel(ctx, a, KindResource, "x", "", ""))
	chk[Channel](t)(f.svc.JoinChannel(ctx, b, ch.ID))
	const total = 2*PageSize + 7
	for range total {
		chk[int64](t)(f.svc.Send(ctx, a, ch.ID, MsgNote, "m"))
	}
	walk := func(all bool) int {
		seen, after := 0, int64(0)
		for {
			page := chk[Page](t)(f.svc.ReadPage(ctx, b, ch.ID, all, after))
			seen += len(page.Messages)
			if page.Next == 0 {
				return seen
			}
			after = page.Next
		}
	}
	if got := walk(false); got != total {
		t.Errorf("unread walk = %d of %d", got, total)
	}
	if got := walk(true); got != total {
		t.Errorf("full walk = %d of %d", got, total)
	}
	noerr(t, f.svc.CloseChannel(ctx, a, ch.ID, CloseInput{}))
	if got := walk(true); got != total {
		t.Errorf("sealed walk = %d of %d", got, total)
	}
	if msgs := chk[[]Message](t)(f.svc.Read(ctx, b, ch.ID, false)); len(msgs) != total {
		t.Errorf("sealed read = %d of %d", len(msgs), total)
	}
}

func TestOnlyAnnouncersOpenAndCloseTheAnnouncementChannel(t *testing.T) {
	f := newFixture(t, reachByUser(map[string]Reach{"admin": ReachWorkspace}), nil)
	ctx := context.Background()
	admin, dev := who("admin", "", "adm"), who("dev", "", "d")
	if _, err := f.svc.OpenChannel(ctx, dev, KindAnnouncement, "", "", ""); !errors.Is(err, ErrNotAllowed) {
		t.Errorf("open error = %v", err)
	}
	ann := chk[Channel](t)(f.svc.OpenChannel(ctx, admin, KindAnnouncement, "", "", ""))
	chk[Channel](t)(f.svc.JoinChannel(ctx, dev, ann.ID))
	if err := f.svc.CloseChannel(ctx, dev, ann.ID, CloseInput{}); !errors.Is(err, ErrNotAllowed) {
		t.Errorf("close error = %v", err)
	}
}

func TestSweepClosesIdleChannelsThenErasesThem(t *testing.T) {
	var armed []time.Time
	f := newFixture(t, FixedPolicy{Level: ReachOwn}, func(o *Options) {
		o.IdleClose, o.KeepClosed = time.Hour, 24*time.Hour
		o.OnDeadline = func(_ context.Context, _, _ string, at time.Time) error {
			armed = append(armed, at)
			return nil
		}
	})
	ctx := context.Background()
	a := who("u1", "", "a")
	ch := chk[Channel](t)(f.svc.OpenChannel(ctx, a, KindResource, "x", "", ""))
	f.clk.advance(30 * time.Minute)
	chk[int64](t)(f.svc.Send(ctx, a, ch.ID, MsgNote, "still here"))
	if len(armed) != 2 || !armed[1].Equal(f.clk.now().Add(time.Hour)) {
		t.Fatalf("armed = %v", armed)
	}
	f.clk.advance(45 * time.Minute)
	next := chk[time.Time](t)(f.svc.Sweep(ctx, "w1", ch.ID))
	if !next.Equal(f.clk.now().Add(15 * time.Minute)) {
		t.Fatalf("next = %v", next)
	}
	f.clk.advance(15 * time.Minute)
	next = chk[time.Time](t)(f.svc.Sweep(ctx, "w1", ch.ID))
	if !next.Equal(f.clk.now().Add(24 * time.Hour)) {
		t.Fatalf("next after idle close = %v", next)
	}
	if msgs := chk[[]Message](t)(f.svc.Read(ctx, a, ch.ID, false)); len(msgs) != 1 {
		t.Errorf("transcript = %v", msgs)
	}
	f.clk.advance(24 * time.Hour)
	if next = chk[time.Time](t)(f.svc.Sweep(ctx, "w1", ch.ID)); !next.IsZero() {
		t.Fatalf("next after erase = %v", next)
	}
	if _, err := f.svc.Read(ctx, a, ch.ID, true); !errors.Is(err, ErrNotFound) {
		t.Errorf("read after erase = %v", err)
	}
}

func TestSummaryNamesItsParticipants(t *testing.T) {
	f := newFixture(t, FixedPolicy{Level: ReachOwn}, nil)
	ctx := context.Background()
	a, b := who("u1", "", "a"), who("u1", "", "b")
	a.Attrs = "narrow"
	ch := chk[Channel](t)(f.svc.OpenChannel(ctx, a, KindTask, "T-12", "", ""))
	chk[Channel](t)(f.svc.JoinChannel(ctx, b, ch.ID))
	noerr(t, f.svc.CloseChannel(ctx, b, ch.ID, CloseInput{}))
	got := f.feed.got[0]
	if got.ClosedBy.Session != "b" || len(got.Participants) != 2 || got.Participants[0].Attrs != "narrow" {
		t.Errorf("summary = %+v", got)
	}
}

func TestStoreFromTheFirstVersionStillOpens(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "c.db")
	sealer := chk[*KeySealer](t)(LoadKeySealer(filepath.Join(dir, "key")))
	db := chk[*sql.DB](t)(sql.Open("sqlite", "file:"+path))
	body := chk[[]byte](t)(sealer.Seal("old", []byte("kept")))
	for _, q := range []struct {
		stmt string
		args []any
	}{
		{schema, nil},
		{`INSERT INTO presence VALUES ('w1','b','u2','red','test',1)`, nil},
		{`INSERT INTO channels (id, workspace, kind, resource, name, reach, owner_user, owner_team, allowed, created) VALUES ('old','w1','team','','n','team','u1','red','',1)`, nil},
		{`INSERT INTO members (channel, session, user) VALUES ('old','a','u1'), ('old','b','u2')`, nil},
		{`INSERT INTO messages (channel, session, user, kind, body, at) VALUES ('old','b','u2','note',?,1)`, []any{body}},
	} {
		if _, err := db.Exec(q.stmt, q.args...); err != nil {
			t.Fatal(err)
		}
	}
	noerr(t, db.Close())
	for range 2 {
		svc := chk[*Service](t)(Open(Options{Path: path, Policy: FixedPolicy{Level: ReachTeam}, Sealer: sealer}))
		msgs, err := svc.Read(context.Background(), who("u1", "red", "a"), "old", true)
		if err != nil || len(msgs) != 1 || msgs[0].Body != "kept" {
			t.Errorf("read = %v, %v", msgs, err)
		}
		noerr(t, svc.Close())
	}
}

func TestToolArgumentsAreRefusedNotTrimmed(t *testing.T) {
	f := newFixture(t, FixedPolicy{Level: ReachOwn}, nil)
	ctx := context.Background()
	a := who("u1", "", "a")
	ch := chk[Channel](t)(f.svc.OpenChannel(ctx, a, KindResource, "x", "", ""))
	if _, err := f.svc.Call(ctx, a, "close_channel", map[string]any{"channel_id": ch.ID, "decisions": []any{"ok", 4.0}}); !errors.Is(err, ErrBadInput) {
		t.Errorf("close with a non string decision = %v", err)
	}
}

func TestSendReportsHowManyMembersCanReadIt(t *testing.T) {
	f := newFixture(t, FixedPolicy{Level: ReachWorkspace}, func(o *Options) {
		o.Access = accessFunc(func(v, a Identity) (bool, error) { return v.Attrs == "wide" || a.Attrs == "shared", nil })
	})
	ctx := context.Background()
	owner, listener, hidden := who("u1", "", "a"), who("u2", "", "b"), who("u3", "", "c")
	owner.Attrs, listener.Attrs, hidden.Attrs = "shared", "wide", "private"
	ch := chk[Channel](t)(f.svc.OpenChannel(ctx, owner, KindResource, "x", "", ""))
	for _, w := range []Identity{listener, hidden} {
		chk[Channel](t)(f.svc.JoinChannel(ctx, w, ch.ID))
	}
	res := chk[Result](t)(f.svc.Call(ctx, hidden, "write_message", map[string]any{"channel_id": ch.ID, "kind": "note", "body": "hello"}))
	sent := res.Data.(map[string]any)
	if sent["readers"] != 1 || sent["other_members"] != 2 {
		t.Errorf("sent = %v", sent)
	}
	chk[[]Session](t)(f.svc.SessionList(ctx, owner, ""))
	if _, err := f.svc.OpenChannel(ctx, hidden, KindDirect, "", "", "a"); !errors.Is(err, ErrNotVisible) {
		t.Errorf("direct channel to a session that cannot see the sender = %v", err)
	}
}

func TestOpeningAResourceJoinsTheVisibleChannelOnIt(t *testing.T) {
	f := newFixture(t, reachByUser(map[string]Reach{"u1": ReachWorkspace, "u2": ReachTeam, "u3": ReachOwn}), nil)
	ctx := context.Background()
	wide := chk[Channel](t)(f.svc.OpenChannel(ctx, who("u1", "red", "a"), KindResource, "x", "", ""))
	mate := chk[Channel](t)(f.svc.OpenChannel(ctx, who("u2", "red", "b"), KindResource, "x", "", ""))
	alone := chk[Channel](t)(f.svc.OpenChannel(ctx, who("u3", "red", "c"), KindResource, "x", "", ""))
	if mate.ID != wide.ID || alone.ID == wide.ID {
		t.Errorf("channels = %s, %s, %s", wide.ID, mate.ID, alone.ID)
	}
}

type remoteRecorder struct {
	tool string
	args map[string]any
}

func (r *remoteRecorder) Call(_ context.Context, tool string, args map[string]any) (string, error) {
	r.tool, r.args = tool, args
	return "stored", nil
}

func TestHostedChannelCallsLeaveOnlyWhenAsked(t *testing.T) {
	remote := &remoteRecorder{}
	f := newFixture(t, FixedPolicy{Level: ReachOwn}, func(o *Options) { o.Remote = remote })
	ctx := context.Background()
	a := who("u1", "", "a")
	ch := chk[Channel](t)(f.svc.OpenChannel(ctx, a, KindResource, "x", "", ""))
	chk[Result](t)(f.svc.Call(ctx, a, "write_message", map[string]any{"channel_id": ch.ID, "kind": "note", "body": "local"}))
	if remote.tool != "" {
		t.Fatalf("a local message was forwarded: %v", remote.args)
	}
	send := map[string]any{"channel_id": "h1", "kind": "note", "body": "hello", "hosted": true}
	res := chk[Result](t)(f.svc.Call(ctx, a, "write_message", send))
	if _, leaked := remote.args["hosted"]; res.Data != "stored" || remote.tool != "write_message" || remote.args["body"] != "hello" || leaked {
		t.Errorf("result %v, forwarded %s %v", res.Data, remote.tool, remote.args)
	}
	remote.tool = ""
	send["body"] = "password = hunter2hunter2"
	if _, err := f.svc.Call(ctx, a, "write_message", send); !errors.Is(err, ErrScreened) || remote.tool != "" {
		t.Errorf("a secret was forwarded: %v, %s", err, remote.tool)
	}
	for tool, args := range map[string]map[string]any{"claim_resource": {"resource": "x", "hosted": true}, "read_message": {"channel_id": "h1", "hosted": "yes"}} {
		if _, err := f.svc.Call(ctx, a, tool, args); !errors.Is(err, ErrBadInput) {
			t.Errorf("%s error = %v", tool, err)
		}
	}
	plain := newFixture(t, FixedPolicy{Level: ReachOwn}, nil)
	if _, err := plain.svc.Call(ctx, a, "list_channels", map[string]any{"hosted": true}); !errors.Is(err, ErrBadInput) {
		t.Errorf("hosted call without a hosted service = %v", err)
	}
}

type failingRemote struct{}

func (failingRemote) Call(context.Context, string, map[string]any) (string, error) {
	return "", errors.New("offline")
}

func TestACallFindsWhereItsChannelLives(t *testing.T) {
	remote := &remoteRecorder{}
	f := newFixture(t, FixedPolicy{Level: ReachOwn}, func(o *Options) { o.Remote = remote })
	ctx := context.Background()
	a, b := who("u1", "", "a"), who("u1", "", "b")
	chk[Channel](t)(f.svc.OpenChannel(ctx, b, KindTask, "B-1", "", ""))
	call := func(tool string, args map[string]any) (Result, error) {
		remote.tool = ""
		return f.svc.Call(ctx, a, tool, args)
	}
	for _, args := range []map[string]any{{"kind": "direct", "peer": "b"}, {"kind": "task", "resource": "AB-1"}} {
		opened := chk[Result](t)(call("open_channel", args)).Data.(Channel)
		chk[Result](t)(call("write_message", map[string]any{"channel_id": opened.ID, "kind": "note", "body": "here"}))
		if remote.tool != "" {
			t.Errorf("%v left the machine: %v", args, remote.args)
		}
	}
	for tool, args := range map[string]map[string]any{
		"open_channel":  {"kind": "direct", "peer": "elsewhere"},
		"join_channel":  {"channel_id": "h1"},
		"write_message": {"channel_id": "h1", "kind": "note", "body": "hello"},
		"read_message":  {"channel_id": "h1"},
		"close_channel": {"channel_id": "h1"},
	} {
		if res, err := call(tool, args); err != nil || res.Data != "stored" || remote.tool != tool {
			t.Errorf("%s = %v, %v, forwarded %q", tool, res, err, remote.tool)
		}
		args["hosted"] = false
		if _, err := call(tool, args); remote.tool != "" || (err == nil && tool != "open_channel") {
			t.Errorf("%s with hosted false = %v, forwarded %q", tool, err, remote.tool)
		}
	}
	if _, err := call("write_message", map[string]any{"channel_id": "h1", "kind": "note", "body": "password = hunter2hunter2"}); !errors.Is(err, ErrScreened) || remote.tool != "" {
		t.Errorf("a secret was forwarded: %v", err)
	}
	for _, tool := range []string{"session_list", "list_channels"} {
		if res := chk[Result](t)(call(tool, map[string]any{})); res.Hosted != "stored" || res.Data == nil {
			t.Errorf("%s = %+v", tool, res)
		}
		if res := chk[Result](t)(call(tool, map[string]any{"hosted": false})); res.Hosted != "" || remote.tool != "" {
			t.Errorf("%s with hosted false = %+v", tool, res)
		}
	}
	offline := newFixture(t, FixedPolicy{Level: ReachOwn}, func(o *Options) { o.Remote = failingRemote{} })
	if res := chk[Result](t)(offline.svc.Call(ctx, a, "session_list", map[string]any{})); len(res.Notes) != 1 {
		t.Errorf("an unread hosted list was not reported: %+v", res)
	}
}

func TestRetentionShorterThanSealingErasesWithoutSealing(t *testing.T) {
	f := newFixture(t, FixedPolicy{Level: ReachOwn}, func(o *Options) { o.HotAfterClose, o.KeepClosed = 48*time.Hour, 24*time.Hour })
	ctx := context.Background()
	a := who("u1", "", "a")
	ch := chk[Channel](t)(f.svc.OpenChannel(ctx, a, KindResource, "x", "", ""))
	chk[int64](t)(f.svc.Send(ctx, a, ch.ID, MsgNote, "hello"))
	noerr(t, f.svc.CloseChannel(ctx, a, ch.ID, CloseInput{}))
	f.clk.advance(23 * time.Hour)
	if next := chk[time.Time](t)(f.svc.Sweep(ctx, "w1", ch.ID)); !next.Equal(f.clk.now().Add(time.Hour)) {
		t.Fatalf("next = %v", next)
	}
	if c := chk[ChannelRecord](t)(f.svc.store.Channel(ctx, "w1", ch.ID)); c.Sealed {
		t.Error("the channel was sealed")
	}
	f.clk.advance(time.Hour)
	chk[time.Time](t)(f.svc.Sweep(ctx, "w1", ch.ID))
	if _, err := f.svc.Read(ctx, a, ch.ID, true); !errors.Is(err, ErrNotFound) {
		t.Errorf("read after erase = %v", err)
	}
}
