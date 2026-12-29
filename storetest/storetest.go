package storetest

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/Telara-Labs/vibrations"
)

type Fixture struct {
	Store          coordination.Store
	Workspace      string
	OtherWorkspace string
	Body           func(channel, text string) []byte
	NoClaimNotes   bool
	NoSegments     bool
	Attrs          func(session string) string
}

var start = time.Date(2026, 1, 5, 9, 0, 0, 0, time.UTC)

type suite struct {
	Fixture
	t   *testing.T
	ctx context.Context
}

func Run(t *testing.T, open func(t *testing.T) Fixture) {
	for name, test := range map[string]func(*suite){
		"presence and claims":             (*suite).presence,
		"one live channel per key":        (*suite).channels,
		"messages and unread":             (*suite).messages,
		"concurrent senders lose nothing": (*suite).concurrent,
		"close, seal and erase":           (*suite).lifecycle,
		"other workspace sees nothing":    (*suite).isolation,
		"claims end and renew":            (*suite).claims,
		"unread by author":                (*suite).unread,
		"text is returned unchanged":      (*suite).text,
		"concurrent opens give one":       (*suite).racingOpens,
		"readers never skip a message":    (*suite).racingReaders,
		"close meets senders":             (*suite).racingClose,
		"same names in two workspaces":    (*suite).namesakes,
	} {
		t.Run(name, func(t *testing.T) {
			test(&suite{Fixture: open(t), t: t, ctx: context.Background()})
		})
	}
}

func newID(t *testing.T) string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:])
}

func (s *suite) ok(err error) {
	s.t.Helper()
	if err != nil {
		s.t.Fatal(err)
	}
}

func (s *suite) want(cond bool, format string, args ...any) {
	s.t.Helper()
	if !cond {
		s.t.Errorf(format, args...)
	}
}

func (s *suite) who(session string) coordination.Identity {
	attrs := "attrs-" + session
	if s.Attrs != nil {
		attrs = s.Attrs(session)
	}
	return coordination.Identity{Workspace: s.Workspace, User: "user-" + session, Team: "team", Session: session, Client: "test", Attrs: attrs}
}

func (s *suite) event(who coordination.Identity, action, target string) coordination.AuditEvent {
	return coordination.AuditEvent{At: start, Actor: who, Action: action, Target: target}
}

func (s *suite) open(owner coordination.Identity, key string) coordination.ChannelRecord {
	s.t.Helper()
	c, err := s.Store.OpenChannel(s.ctx, coordination.ChannelRecord{
		ID: newID(s.t), Key: key, Workspace: s.Workspace, Kind: coordination.KindResource, Resource: "ticket:T-1",
		Name: "name", Reach: coordination.ReachTeam, Owner: owner, Created: start, Active: start,
	}, s.event(owner, "open_channel", ""))
	s.ok(err)
	s.ok(s.Store.Join(s.ctx, s.Workspace, c.ID, []coordination.Identity{owner}, start, nil))
	return c
}

func (s *suite) send(c coordination.ChannelRecord, author coordination.Identity, text string, limit int) (int64, error) {
	return s.Store.AppendMessage(s.ctx, coordination.MessageRecord{Workspace: s.Workspace, Channel: c.ID, Author: author,
		Kind: coordination.MsgNote, Body: s.Body(c.ID, text), At: start.Add(time.Minute)}, limit, s.event(author, "send", c.ID))
}

func (s *suite) presence() {
	a, b := s.who("a"), s.who("b")
	s.ok(s.Store.Touch(s.ctx, a, start))
	s.ok(s.Store.Touch(s.ctx, b, start))
	got, live, err := s.Store.Session(s.ctx, s.Workspace, "a", start.Add(-time.Minute))
	s.ok(err)
	s.want(live && got.User == a.User && got.Attrs == a.Attrs, "session = %+v, %v", got, live)
	_, live, err = s.Store.Session(s.ctx, s.Workspace, "missing", start.Add(-time.Minute))
	s.ok(err)
	s.want(!live, "a missing session is live")
	claim := coordination.ClaimRecord{Holder: a, Resource: "ticket:T-1", Expires: start.Add(time.Hour)}
	if !s.NoClaimNotes {
		claim.Note = "editing"
	}
	s.ok(s.Store.Claim(s.ctx, claim, start, s.event(a, "claim", claim.Resource)))
	held, err := s.Store.Claims(s.ctx, s.Workspace, claim.Resource, start)
	s.ok(err)
	s.want(len(held) == 1 && held[0].Note == claim.Note && held[0].Holder.Session == "a" && held[0].Holder.Attrs == a.Attrs, "claims = %+v", held)
	sessions, err := s.Store.Sessions(s.ctx, s.Workspace, start.Add(-time.Minute), start)
	s.ok(err)
	s.want(len(sessions) == 2, "sessions = %+v", sessions)
	for _, x := range sessions {
		s.want(slices.Contains(x.Claims, claim.Resource) == (x.Session == "a"), "claims of %s = %v", x.Session, x.Claims)
	}
	fresh, err := s.Store.MarkNoted(s.ctx, b, "a", claim.Resource)
	s.ok(err)
	again, err := s.Store.MarkNoted(s.ctx, b, "a", claim.Resource)
	s.ok(err)
	s.want(fresh && !again, "noted = %v then %v", fresh, again)
	released, err := s.Store.Release(s.ctx, a, claim.Resource, s.event(a, "release", claim.Resource))
	s.ok(err)
	again, err = s.Store.Release(s.ctx, a, claim.Resource, s.event(a, "release", claim.Resource))
	s.ok(err)
	s.want(released && !again, "released = %v then %v", released, again)
	held, err = s.Store.Claims(s.ctx, s.Workspace, claim.Resource, start)
	s.ok(err)
	s.want(len(held) == 0, "claims after release = %+v", held)
}

func (s *suite) channels() {
	a, b := s.who("a"), s.who("b")
	first := s.open(a, "k1")
	same := s.open(b, "k1")
	s.want(same.ID == first.ID && same.Owner.User == a.User && same.Owner.Attrs == a.Attrs, "second open = %+v, first %+v", same, first)
	s.want(first.Created.Equal(start) && first.Reach == coordination.ReachTeam && first.Resource == "ticket:T-1" && !first.Closed(), "channel = %+v", first)
	s.ok(s.Store.CloseChannel(s.ctx, s.Workspace, first.ID, start, s.event(a, "close_channel", first.ID)))
	next := s.open(b, "k1")
	s.want(next.ID != first.ID, "a closed channel was reopened")
	open, err := s.Store.OpenChannels(s.ctx, s.Workspace)
	s.ok(err)
	s.want(len(open) == 1 && open[0].ID == next.ID, "open channels = %+v", open)
	err = s.Store.Join(s.ctx, s.Workspace, first.ID, []coordination.Identity{b}, start, nil)
	s.want(errors.Is(err, coordination.ErrClosed), "join after close = %v", err)
	_, err = s.Store.Channel(s.ctx, s.Workspace, newID(s.t))
	s.want(errors.Is(err, coordination.ErrNotFound), "missing channel = %v", err)
}

func (s *suite) messages() {
	a, b := s.who("a"), s.who("b")
	c := s.open(a, "k1")
	s.ok(s.Store.Join(s.ctx, s.Workspace, c.ID, []coordination.Identity{b}, start, nil))
	var last int64
	for i := range 3 {
		id, err := s.send(c, a, fmt.Sprintf("m%d", i), 3)
		s.ok(err)
		s.want(id > last, "message id %d follows %d", id, last)
		last = id
	}
	_, err := s.send(c, a, "over", 3)
	s.want(errors.Is(err, coordination.ErrChannelFull), "send past the limit = %v", err)
	unread, err := s.Store.Unread(s.ctx, s.Workspace, "b")
	s.ok(err)
	s.want(len(unread) == 1 && unread[0].Count == 3 && unread[0].Channel.ID == c.ID && unread[0].Author.Attrs == a.Attrs, "unread = %+v", unread)
	own, err := s.Store.Unread(s.ctx, s.Workspace, "a")
	s.ok(err)
	s.want(len(own) == 0, "own messages are unread: %+v", own)
	page, err := s.Store.Messages(s.ctx, s.Workspace, c.ID, 0, 2)
	s.ok(err)
	s.want(len(page) == 2 && string(page[0].Body) == string(s.Body(c.ID, "m0")) && page[0].Author.Attrs == a.Attrs, "page = %+v", page)
	rest, err := s.Store.Messages(s.ctx, s.Workspace, c.ID, page[1].ID, 2)
	s.ok(err)
	s.want(len(rest) == 1 && rest[0].ID == last, "rest = %+v", rest)
	s.ok(s.Store.MarkRead(s.ctx, s.Workspace, c.ID, "b", last))
	s.ok(s.Store.MarkRead(s.ctx, s.Workspace, c.ID, "b", page[0].ID))
	m, member, err := s.Store.Member(s.ctx, s.Workspace, c.ID, "b")
	s.ok(err)
	s.want(member && m.LastRead == last, "read position = %+v, %v", m, member)
	fresh, err := s.Store.Channel(s.ctx, s.Workspace, c.ID)
	s.ok(err)
	s.want(fresh.Active.Equal(start.Add(time.Minute)), "last activity = %v", fresh.Active)
}

func (s *suite) concurrent() {
	a := s.who("a")
	c := s.open(a, "k1")
	const senders, each, limit = 4, 10, 35
	var wg sync.WaitGroup
	var mu sync.Mutex
	sent, full := map[int64]bool{}, 0
	for i := range senders {
		wg.Go(func() {
			for range each {
				id, err := s.send(c, s.who(fmt.Sprintf("s%d", i)), "m", limit)
				mu.Lock()
				switch {
				case errors.Is(err, coordination.ErrChannelFull):
					full++
				case err != nil:
					s.t.Error(err)
				default:
					sent[id] = true
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	stored, err := s.Store.Messages(s.ctx, s.Workspace, c.ID, 0, senders*each)
	s.ok(err)
	s.want(len(sent) == limit && full == senders*each-limit && len(stored) == limit, "sent %d, refused %d, stored %d", len(sent), full, len(stored))
}

func (s *suite) lifecycle() {
	a := s.who("a")
	c := s.open(a, "k1")
	_, err := s.send(c, a, "kept", 10)
	s.ok(err)
	at := start.Add(time.Hour)
	s.ok(s.Store.CloseChannel(s.ctx, s.Workspace, c.ID, at, s.event(a, "close_channel", c.ID)))
	err = s.Store.CloseChannel(s.ctx, s.Workspace, c.ID, at, s.event(a, "close_channel", c.ID))
	s.want(errors.Is(err, coordination.ErrClosed), "second close = %v", err)
	_, err = s.send(c, a, "late", 10)
	s.want(errors.Is(err, coordination.ErrClosed), "send after close = %v", err)
	if s.NoSegments {
		s.erased(c)
		return
	}
	segment := coordination.Segment{Body: s.Body(c.ID, "segment\x00\xff"), Count: 1}
	s.ok(s.Store.Seal(s.ctx, s.Workspace, c.ID, segment))
	s.ok(s.Store.Seal(s.ctx, s.Workspace, c.ID, coordination.Segment{Body: s.Body(c.ID, "empty")}))
	got, err := s.Store.Segment(s.ctx, s.Workspace, c.ID)
	s.ok(err)
	s.want(string(got.Body) == string(segment.Body) && got.Count == 1, "segment = %+v", got)
	closed, err := s.Store.Channel(s.ctx, s.Workspace, c.ID)
	s.ok(err)
	s.want(closed.Sealed && closed.ClosedAt.Equal(at), "closed channel = %+v", closed)
	rows, err := s.Store.Messages(s.ctx, s.Workspace, c.ID, 0, 10)
	s.ok(err)
	s.want(len(rows) == 0, "messages after seal = %+v", rows)
	s.erased(c)
	_, err = s.Store.Segment(s.ctx, s.Workspace, c.ID)
	s.want(err != nil, "the segment survived erase")
}

func (s *suite) erased(c coordination.ChannelRecord) {
	s.t.Helper()
	s.ok(s.Store.Erase(s.ctx, s.Workspace, c.ID, s.event(c.Owner, "erase_channel", c.ID)))
	_, err := s.Store.Channel(s.ctx, s.Workspace, c.ID)
	s.want(errors.Is(err, coordination.ErrNotFound), "channel after erase = %v", err)
	rows, err := s.Store.Messages(s.ctx, s.Workspace, c.ID, 0, 10)
	s.ok(err)
	s.want(len(rows) == 0, "messages after erase = %+v", rows)
}

func (s *suite) isolation() {
	a := s.who("a")
	c := s.open(a, "k1")
	_, err := s.send(c, a, "private", 10)
	s.ok(err)
	s.ok(s.Store.Touch(s.ctx, a, start))
	other := s.OtherWorkspace
	_, err = s.Store.Channel(s.ctx, other, c.ID)
	s.want(errors.Is(err, coordination.ErrNotFound) || errors.Is(err, coordination.ErrNotVisible), "channel from another workspace = %v", err)
	open, err := s.Store.OpenChannels(s.ctx, other)
	s.ok(err)
	rows, err := s.Store.Messages(s.ctx, other, c.ID, 0, 10)
	s.ok(err)
	unread, err := s.Store.Unread(s.ctx, other, "a")
	s.ok(err)
	members, err := s.Store.Members(s.ctx, other, c.ID)
	s.ok(err)
	_, live, err := s.Store.Session(s.ctx, other, "a", start.Add(-time.Minute))
	s.ok(err)
	s.want(len(open)+len(rows)+len(unread)+len(members) == 0 && !live, "another workspace read %v %v %v %v %v", open, rows, unread, members, live)
	stranger := a
	stranger.Workspace = other
	_, err = s.Store.AppendMessage(s.ctx, coordination.MessageRecord{Workspace: other, Channel: c.ID, Author: stranger, Kind: coordination.MsgNote,
		Body: s.Body(c.ID, "x"), At: start}, 10, s.event(stranger, "send", c.ID))
	s.want(errors.Is(err, coordination.ErrNotFound), "append from another workspace = %v", err)
	err = s.Store.CloseChannel(s.ctx, other, c.ID, start, s.event(stranger, "close_channel", c.ID))
	s.want(errors.Is(err, coordination.ErrNotFound), "close from another workspace = %v", err)
	s.ok(s.Store.Erase(s.ctx, other, c.ID, s.event(stranger, "erase_channel", c.ID)))
	rows, err = s.Store.Messages(s.ctx, s.Workspace, c.ID, 0, 10)
	s.ok(err)
	s.want(len(rows) == 1, "messages after another workspace acted = %d", len(rows))
}

func (s *suite) claims() {
	a, b := s.who("a"), s.who("b")
	for _, w := range []coordination.Identity{a, b} {
		s.ok(s.Store.Touch(s.ctx, w, start))
	}
	claim := func(w coordination.Identity, resource string, ends time.Duration) {
		s.ok(s.Store.Claim(s.ctx, coordination.ClaimRecord{Holder: w, Resource: resource, Expires: start.Add(ends)}, start, s.event(w, "claim", resource)))
	}
	holders := func(resource string, at time.Duration) string {
		held, err := s.Store.Claims(s.ctx, s.Workspace, resource, start.Add(at))
		s.ok(err)
		var out []string
		for _, h := range held {
			out = append(out, h.Holder.Session)
		}
		slices.Sort(out)
		return fmt.Sprint(out)
	}
	claim(a, "ticket:T-1", time.Minute)
	claim(b, "ticket:T-1", time.Hour)
	claim(a, "ticket:T-2", time.Hour)
	s.want(holders("ticket:T-1", 0) == "[a b]", "holders = %s", holders("ticket:T-1", 0))
	s.want(holders("ticket:T-1", time.Minute-time.Millisecond) == "[a b]", "holders before the end = %s", holders("ticket:T-1", time.Minute-time.Millisecond))
	s.want(holders("ticket:T-1", time.Minute) == "[b]", "holders at the end = %s", holders("ticket:T-1", time.Minute))
	claim(a, "ticket:T-1", 30*time.Minute)
	s.want(holders("ticket:T-1", time.Minute) == "[a b]", "holders after renewal = %s", holders("ticket:T-1", time.Minute))
	c := s.open(a, "k1")
	owned, err := s.Store.MemberClaims(s.ctx, s.Workspace, c.ID)
	s.ok(err)
	s.want(fmt.Sprint(owned) == "[ticket:T-1 ticket:T-2]", "claims of members = %v", owned)
	released, err := s.Store.Release(s.ctx, b, "ticket:T-2", s.event(b, "release", "ticket:T-2"))
	s.ok(err)
	s.want(!released && holders("ticket:T-2", 0) == "[a]", "a session released another one's claim")
}

func (s *suite) unread() {
	a, b, reader := s.who("a"), s.who("b"), s.who("r")
	c, other := s.open(a, "k1"), s.open(b, "k2")
	s.ok(s.Store.Join(s.ctx, s.Workspace, c.ID, []coordination.Identity{b, reader}, start, nil))
	var ids []int64
	for _, w := range []coordination.Identity{a, b, a, reader, a} {
		id, err := s.send(c, w, "m", 50)
		s.ok(err)
		ids = append(ids, id)
	}
	_, err := s.send(other, b, "not a member", 50)
	s.ok(err)
	counts := func() string {
		rows, err := s.Store.Unread(s.ctx, s.Workspace, "r")
		s.ok(err)
		out := map[string]int{}
		for _, u := range rows {
			s.want(u.Channel.ID == c.ID, "unread in a channel never joined: %+v", u)
			out[u.Author.Session] += u.Count
		}
		return fmt.Sprint(out)
	}
	s.want(counts() == "map[a:3 b:1]", "unread = %s", counts())
	s.ok(s.Store.MarkRead(s.ctx, s.Workspace, c.ID, "r", ids[1]))
	s.want(counts() == "map[a:2]", "unread after two = %s", counts())
	s.ok(s.Store.Join(s.ctx, s.Workspace, c.ID, []coordination.Identity{reader}, start, nil))
	s.want(counts() == "map[a:2]", "joining again moved the read position: %s", counts())
	s.ok(s.Store.CloseChannel(s.ctx, s.Workspace, c.ID, start.Add(time.Hour), s.event(a, "close_channel", c.ID)))
	s.want(counts() == "map[a:2]", "closing hid unread messages: %s", counts())
	s.ok(s.Store.MarkRead(s.ctx, s.Workspace, c.ID, "r", ids[4]))
	s.want(counts() == "map[]", "unread after all = %s", counts())
	s.ok(s.Store.Erase(s.ctx, s.Workspace, other.ID, s.event(b, "erase_channel", other.ID)))
	rows, err := s.Store.Messages(s.ctx, s.Workspace, other.ID, 0, 50)
	s.ok(err)
	s.want(len(rows) == 1, "erasing an open channel left %d of 1 messages", len(rows))
}

func (s *suite) text() {
	a := s.who("a")
	c := s.open(a, "k1")
	bodies := []string{"line one\nline two\r\n\ttabbed", "emoji 👩‍👩‍👧 and 漢字 and \u2028", `{"json": "\"quoted\""} </script> & '; DROP TABLE x; --`, c.ID + "\n" + c.ID, "  spaces kept  ", "x"}
	for _, body := range bodies {
		_, err := s.send(c, a, body, 50)
		s.ok(err)
	}
	rows, err := s.Store.Messages(s.ctx, s.Workspace, c.ID, 0, 50)
	s.ok(err)
	s.want(len(rows) == len(bodies), "%d of %d messages", len(rows), len(bodies))
	for i, m := range rows {
		s.want(string(m.Body) == string(s.Body(c.ID, bodies[i])), "message %d = %q", i, m.Body)
		s.want(m.Kind == coordination.MsgNote && m.At.Equal(start.Add(time.Minute)) && m.Author.User == a.User, "message %d = %+v", i, m)
	}
}

func (s *suite) racingOpens() {
	const openers = 12
	ids := make([]string, openers)
	var wg sync.WaitGroup
	begin := make(chan struct{})
	for i := range openers {
		wg.Go(func() {
			<-begin
			w := s.who(fmt.Sprintf("s%d", i))
			c, err := s.Store.OpenChannel(s.ctx, coordination.ChannelRecord{ID: newID(s.t), Key: "k1", Workspace: s.Workspace, Kind: coordination.KindResource,
				Resource: "ticket:T-1", Reach: coordination.ReachTeam, Owner: w, Created: start, Active: start}, s.event(w, "open_channel", ""))
			if err != nil {
				s.t.Error(err)
			}
			ids[i] = c.ID
		})
	}
	close(begin)
	wg.Wait()
	slices.Sort(ids)
	s.want(ids[0] != "" && len(slices.Compact(ids)) == 1, "openers got channels %v", ids)
}

func (s *suite) racingReaders() {
	a := s.who("a")
	c := s.open(a, "k1")
	const senders, each = 5, 12
	var writers, readers sync.WaitGroup
	done := make(chan struct{})
	follow := func() {
		var last int64
		seen := 0
		for final := false; ; {
			rows, err := s.Store.Messages(s.ctx, s.Workspace, c.ID, last, 7)
			if err != nil {
				s.t.Error(err)
				return
			}
			for _, m := range rows {
				if m.ID <= last {
					s.t.Errorf("message %d follows %d", m.ID, last)
				}
				last = m.ID
				seen++
			}
			if len(rows) > 0 {
				continue
			}
			if final {
				break
			}
			select {
			case <-done:
				final = true
			default:
			}
		}
		if seen != senders*each {
			s.t.Errorf("a reader following the channel saw %d of %d messages", seen, senders*each)
		}
	}
	for range 3 {
		readers.Go(follow)
	}
	for i := range senders {
		writers.Go(func() {
			for range each {
				if _, err := s.send(c, s.who(fmt.Sprintf("s%d", i)), "m", senders*each); err != nil {
					s.t.Error(err)
				}
			}
		})
	}
	writers.Wait()
	close(done)
	readers.Wait()
}

func (s *suite) racingClose() {
	a := s.who("a")
	c := s.open(a, "k1")
	var wg sync.WaitGroup
	var mu sync.Mutex
	accepted, closed := 0, 0
	first := make(chan struct{}, 1000)
	for i := range 4 {
		wg.Go(func() {
			for range 200 {
				_, err := s.send(c, s.who(fmt.Sprintf("s%d", i)), "m", 1000)
				if errors.Is(err, coordination.ErrClosed) {
					return
				}
				if err != nil {
					s.t.Error(err)
					return
				}
				mu.Lock()
				accepted++
				mu.Unlock()
				first <- struct{}{}
			}
		})
	}
	<-first
	for range 3 {
		wg.Go(func() {
			err := s.Store.CloseChannel(s.ctx, s.Workspace, c.ID, start.Add(time.Hour), s.event(a, "close_channel", c.ID))
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				closed++
			} else if !errors.Is(err, coordination.ErrClosed) {
				s.t.Error(err)
			}
		})
	}
	wg.Wait()
	rows, err := s.Store.Messages(s.ctx, s.Workspace, c.ID, 0, 1000)
	s.ok(err)
	s.want(closed == 1 && len(rows) == accepted, "%d closes succeeded, %d messages stored, %d accepted", closed, len(rows), accepted)
}

func (s *suite) namesakes() {
	here, there := s.who("a"), s.who("a")
	there.Workspace = s.OtherWorkspace
	for _, w := range []coordination.Identity{here, there} {
		s.ok(s.Store.Touch(s.ctx, w, start))
		s.ok(s.Store.Claim(s.ctx, coordination.ClaimRecord{Holder: w, Resource: "ticket:T-1", Expires: start.Add(time.Hour)}, start, s.event(w, "claim", "ticket:T-1")))
	}
	mine := s.open(here, "k1")
	theirs, err := s.Store.OpenChannel(s.ctx, coordination.ChannelRecord{ID: newID(s.t), Key: "k1", Workspace: s.OtherWorkspace, Kind: coordination.KindResource,
		Resource: "ticket:T-1", Reach: coordination.ReachTeam, Owner: there, Created: start, Active: start}, s.event(there, "open_channel", ""))
	s.ok(err)
	s.want(mine.ID != theirs.ID && theirs.Workspace == s.OtherWorkspace, "two workspaces share channel %s", mine.ID)
	released, err := s.Store.Release(s.ctx, there, "ticket:T-1", s.event(there, "release", "ticket:T-1"))
	s.ok(err)
	held, err := s.Store.Claims(s.ctx, s.Workspace, "ticket:T-1", start)
	s.ok(err)
	s.want(released && len(held) == 1, "a release in one workspace left %d claims in the other", len(held))
	s.ok(s.Store.CloseChannel(s.ctx, s.OtherWorkspace, theirs.ID, start, s.event(there, "close_channel", theirs.ID)))
	open, err := s.Store.OpenChannels(s.ctx, s.Workspace)
	s.ok(err)
	s.want(len(open) == 1 && open[0].ID == mine.ID, "open channels = %+v", open)
}
