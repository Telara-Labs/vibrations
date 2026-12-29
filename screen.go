package coordination

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"
)

var ErrScreened = errors.New("blocked by content screening")

type ScreenError struct{ Findings []string }

func (e *ScreenError) Error() string {
	return fmt.Sprintf("%s: %s", ErrScreened.Error(), strings.Join(e.Findings, ", "))
}

func (e *ScreenError) Unwrap() error { return ErrScreened }

type ScreenInput struct {
	Who     Identity
	Channel Kind
	Reach   Reach
	Private bool
	Text    string
}

type Screener interface {
	Screen(ctx context.Context, in ScreenInput) ([]string, error)
}

type PolicyRule struct {
	Name    string
	Pattern string
}

type PatternScreener struct {
	Rules []PolicyRule
	rules []compiledRule
}

type compiledRule struct {
	name string
	re   *regexp.Regexp
}

func NewPatternScreener(rules []PolicyRule) (*PatternScreener, error) {
	p := &PatternScreener{Rules: rules}
	for _, r := range rules {
		re, err := regexp.Compile(r.Pattern)
		if err != nil {
			return nil, fmt.Errorf("policy rule %q: %w", r.Name, err)
		}
		if r.Name == "" {
			return nil, fmt.Errorf("%w: policy rule needs a name", ErrBadInput)
		}
		p.rules = append(p.rules, compiledRule{name: r.Name, re: re})
	}
	return p, nil
}

var secretPatterns = []struct {
	name string
	re   *regexp.Regexp
}{
	{"aws access key", regexp.MustCompile(`\b(?:AKIA|ASIA)[0-9A-Z]{16}\b`)},
	{"private key", regexp.MustCompile(`-----BEGIN [A-Z ]*PRIVATE KEY-----`)},
	{"github token", regexp.MustCompile(`\bgh[pousr]_[A-Za-z0-9]{30,}\b|\bgithub_pat_[A-Za-z0-9_]{20,}`)},
	{"gitlab token", regexp.MustCompile(`\bgl(?:pat|ptt|dt|rt|cbt)-[A-Za-z0-9_\-]{20,}`)},
	{"slack token", regexp.MustCompile(`\bxox[abprs]-[A-Za-z0-9-]{10,}\b`)},
	{"google api key", regexp.MustCompile(`\bAIza[0-9A-Za-z_\-]{35}\b`)},
	{"api secret key", regexp.MustCompile(`\bsk-[A-Za-z0-9_\-]{20,}\b`)},
	{"jwt", regexp.MustCompile(`\beyJ[A-Za-z0-9_\-]{8,}\.[A-Za-z0-9_\-]{8,}\.[A-Za-z0-9_\-]{8,}\b`)},
	{"bearer token", regexp.MustCompile(`(?i)\bbearer\s+[A-Za-z0-9._\-]{20,}`)},
	{"credential assignment", regexp.MustCompile(`(?i)(?:api[_-]?key|access[_-]?key|secret|token|password|passwd|private[_-]?key)["']?\s*[:=]\s*["']?[A-Za-z0-9_\-/+=.]{8,}`)},
	{"credential in a url", regexp.MustCompile(`(?i)\b[a-z][a-z0-9+.\-]*://[^\s/:@]*:[^\s/@]+@`)},
}

var piiPatterns = []struct {
	name string
	re   *regexp.Regexp
}{
	{"email address", regexp.MustCompile(`[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}`)},
	{"phone number", regexp.MustCompile(`(?:\+?\d{1,2}[ .\-])?\(?\d{3}\)?[ .\-]\d{3}[ .\-]\d{4}\b`)},
	{"us social security number", regexp.MustCompile(`\b\d{3}-\d{2}-\d{4}\b`)},
}

var cardPattern = regexp.MustCompile(`\b(?:\d[ \-]?){13,19}\b`)

func luhn(digits string) bool {
	sum, alt := 0, false
	for i := len(digits) - 1; i >= 0; i-- {
		d := int(digits[i] - '0')
		if alt {
			d *= 2
			if d > 9 {
				d -= 9
			}
		}
		sum += d
		alt = !alt
	}
	return sum%10 == 0
}

func hasCard(text string) bool {
	for _, m := range cardPattern.FindAllString(text, -1) {
		digits := strings.NewReplacer(" ", "", "-", "").Replace(m)
		if len(digits) >= 13 && len(digits) <= 19 && luhn(digits) {
			return true
		}
	}
	return false
}

func (p *PatternScreener) Screen(_ context.Context, in ScreenInput) ([]string, error) {
	found := map[string]bool{}
	for _, sp := range secretPatterns {
		if sp.re.MatchString(in.Text) {
			found["secret: "+sp.name] = true
		}
	}
	if in.Private {
		for _, pp := range piiPatterns {
			if pp.re.MatchString(in.Text) {
				found["pii: "+pp.name] = true
			}
		}
		if hasCard(in.Text) {
			found["pii: payment card number"] = true
		}
	}
	for _, r := range p.rules {
		if r.re.MatchString(in.Text) {
			found["policy: "+r.name] = true
		}
	}
	out := make([]string, 0, len(found))
	for f := range found {
		out = append(out, f)
	}
	sort.Strings(out)
	return out, nil
}

func (s *Service) screen(ctx context.Context, who Identity, kind Kind, reach Reach, private bool, texts ...string) error {
	text := strings.Join(texts, "\n")
	findings, err := s.opts.Screener.Screen(ctx, ScreenInput{Who: who, Channel: kind, Reach: reach, Private: private, Text: text})
	if err != nil {
		return fmt.Errorf("screen content: %w", err)
	}
	if len(findings) == 0 {
		return nil
	}
	if err := s.record(ctx, who, "screen_blocked", strings.Join(findings, "; ")); err != nil {
		return err
	}
	return &ScreenError{Findings: findings}
}

func isPrivate(c ChannelRecord) bool {
	if c.Kind == KindAnnouncement {
		return false
	}
	return c.Kind == KindDirect || c.Reach != ReachWorkspace
}
