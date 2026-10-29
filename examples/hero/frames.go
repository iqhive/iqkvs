package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/iqhive/banner"

	"github.com/iqhive/iqkvs/memory"
)

// film accumulates frames. cur is the screen being drawn; cut appends a copy
// of it, so a scene changes only what moves between frames.
type film struct {
	err    error
	cur    banner.Frame
	card   banner.Frame // the title card: the wordmark and the tagline
	frames []banner.Frame
}

func (m *film) cut(ms int) {
	f := m.cur
	f.Hold = time.Duration(ms) * time.Millisecond
	m.frames = append(m.frames, f)
}

// build owns iqkvs facts and timing; banner owns drawing and playback.
func build(seed uint64) (banner.Animation, error) {
	m := &film{}
	theme := banner.IQCapsTheme()
	frames, card, err := banner.Opening(banner.Card{
		Word: project, Tagline: tagline, Install: install,
		Theme:         theme,
		TaglineReveal: banner.TaglineWithReveal,
		Points:        []string{interfacePoint, backendsPoint, dependenciesPoint},
		PointInterval: 200 * time.Millisecond,
		Wordmark:      banner.WordmarkOptions{Seed: seed}, ReadHold: 2500 * time.Millisecond,
	})
	if err != nil {
		return banner.Animation{}, err
	}
	m.frames, m.card = frames, card
	m.lookup()
	m.snapshot()
	if m.err != nil {
		return banner.Animation{}, m.err
	}
	m.cur = m.card
	m.cut(3980)
	static := len(m.frames) - 1
	m.cur = banner.Frame{HiveLogo: true}
	m.cur.Center(14, "IQ Hive", banner.Bright)
	m.cur.Center(16, "iqhive.com", banner.Muted)
	m.cut(1000)
	return banner.Animation{
		Frames: m.frames, StaticFrame: static, Theme: theme,
		Title:       "iqkvs — key-value storage for Go",
		Description: "The uppercase IQKVS wordmark resolves from decorative hexadecimal noise. Real in-memory operations show a stored greeting, a hit and an explicit miss without an error; a point-in-time snapshot retains draft while the live store advances to live. A project title card is followed by the IQ Hive logo. Reduced motion displays the project title card.",
		Command:     "go run ./examples/hero",
	}, nil
}

const (
	project           = "iqkvs"
	tagline           = "Capability-aware key-value storage for Go."
	interfacePoint    = "one small interface"
	backendsPoint     = "all your favourite KVS backends"
	dependenciesPoint = "dependency-free core"
	subline           = interfacePoint + " · " + backendsPoint + " · " + dependenciesPoint
	install           = "go get github.com/iqhive/iqkvs"
)

// checked records only the operation error, never fixture keys or values.
func (m *film) checked(err error) {
	if m.err == nil {
		m.err = err
	}
}

// typeLine delegates typing and cursor frames to the shared animation package.
func (m *film) typeLine(y int, line string) {
	frames, cur, err := banner.TypeLine(m.cur, 4, y, line, banner.TypingOptions{})
	m.checked(err)
	if err != nil {
		return
	}
	m.frames = append(m.frames, frames...)
	m.cur = cur
}

func (m *film) lookup() {
	ctx := context.Background()
	store := memory.NewReadMostly(memory.Config{})
	defer func() { m.checked(store.Close()) }()
	m.cur = banner.Frame{}
	m.cur.Text(4, 1, "01 / EXACT-KEY LOOKUP", banner.Muted)
	m.cur.Text(4, 3, "store := memory.NewReadMostly(memory.Config{})", banner.Plain)
	m.typeLine(5, `store.Set(ctx, "greeting", []byte("hello"))`)
	m.checked(store.Set(ctx, "greeting", []byte("hello")))
	m.cur.Text(9, 8, "KEY", banner.Muted)
	m.cur.Text(49, 8, "VALUE", banner.Muted)
	m.cur.Text(9, 10, "greeting", banner.Literal)
	m.cur.Text(49, 10, "hello", banner.Bright)
	for i := range 10 {
		m.cur.Text(25+2*i, 10, "██", banner.On)
		m.cut(45)
	}
	m.typeLine(13, `value, found, err := store.Get(ctx, "greeting")`)
	value, found, err := store.Get(ctx, "greeting")
	m.checked(err)
	m.cur.Text(4, 15, fmt.Sprintf("%q   found: %t   err: %v", value, found, err), banner.Bright)
	m.cut(3000)
	m.typeLine(13, `value, found, err = store.Get(ctx, "absent")`)
	value, found, err = store.Get(ctx, "absent")
	m.checked(err)
	m.cur.Clear(15, 16)
	m.cur.Text(4, 15, fmt.Sprintf("nil: %t   found: %t   err: %v", value == nil, found, err), banner.Changed)
	m.cur.Text(4, 18, "A miss is an ordinary result. No error required.", banner.Muted)
	m.cut(3200)
}

func (m *film) snapshot() {
	ctx := context.Background()
	store := memory.NewReadMostly(memory.Config{})
	defer func() { m.checked(store.Close()) }()
	m.checked(store.Set(ctx, "mode", []byte("draft")))
	snap := store.Snapshot()
	if snap == nil {
		m.checked(errors.New("snapshot unavailable"))
		return
	}
	defer snap.Release()
	m.cur = banner.Frame{}
	m.cur.Text(4, 1, "02 / POINT-IN-TIME SNAPSHOT", banner.Muted)
	m.cur.Text(4, 3, `store.Set(ctx, "mode", []byte("draft"))`, banner.Plain)
	m.typeLine(5, "snap := store.Snapshot()")
	m.cur.Text(7, 8, "LIVE STORE", banner.Muted)
	m.cur.Text(47, 8, "SNAPSHOT", banner.Muted)
	for i, v := range []string{"draft", "review", "ready", "live"} {
		m.checked(store.Set(ctx, "mode", []byte(v)))
		live, found, err := store.Get(ctx, "mode")
		m.checked(err)
		frozen, held := snap.Get("mode")
		if !found || !held {
			m.checked(errors.New("snapshot fixture missing"))
			return
		}
		m.cur.Clear(10, 14)
		m.cur.Text(7, 10, string(live), banner.Changed)
		m.cur.Text(47, 10, string(frozen), banner.Bright)
		m.cur.Text(7, 12, strings.Repeat(string(banner.Full), 6*(i+1)), banner.Bar)
		m.cur.Text(47, 12, strings.Repeat(string(banner.Full), 6), banner.On)
		m.cur.Text(7, 13, fmt.Sprintf("writes since capture: %d", i+1), banner.Muted)
		m.cur.Text(47, 13, "captured view", banner.Muted)
		m.cur.Clear(15, 17)
		m.cur.Text(4, 15, fmt.Sprintf(`store.Set(ctx, "mode", []byte(%q))`, v), banner.Plain)
		m.cur.Text(4, 16, fmt.Sprintf(`snap.Get("mode")  =>  %q, %t`, frozen, held), banner.Literal)
		m.cut(1000)
	}
	m.cur.Text(4, 18, "Later writes change the store. The snapshot keeps its view.", banner.Muted)
	m.cut(2000)
}
