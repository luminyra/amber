package amber

import (
	"cmp"
	"container/list"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/luminyra/cask"
	"github.com/luminyra/lore"
)

// view is the copy of one scope that searches run on.
type view struct {
	// slow is held while the scope is first read or its vectors are made, so
	// that one search does it for all. It is taken before mu, which nobody
	// holds while waiting for something else.
	slow chan struct{}

	mu    sync.Mutex
	read  bool  // whether the scope was read at all
	seq   int64 // the last change it holds
	items map[string]*item
	bytes int64 // roughly what the items take

	// The Store's mu guards these.
	ns   string // does not change
	size int64  // bytes when last counted
	elem *list.Element
}

// item is one version of a fact. It does not change once it is in a view.
type item struct {
	Entry
	terms  []uint32 // digests of the terms, in order
	vector []int8
}

// bytes estimates what an item takes in memory.
func (it *item) bytes() int64 {
	n := 400 + 2*len(it.Key) + len(it.Source) + len(it.Text) + 4*len(it.terms) + len(it.vector)
	for _, v := range it.Visible {
		n += 16 + len(v)
	}
	return int64(n)
}

func (v *view) put(it *item) {
	v.remove(it.Key)
	v.items[it.Key] = it
	v.bytes += it.bytes()
}

func (v *view) remove(name string) {
	if old := v.items[name]; old != nil {
		v.bytes -= old.bytes()
		delete(v.items, name)
	}
}

// termID returns the digest that stands for a term. Two terms of four
// billion share one, which a ranking can bear.
func termID(term string) uint32 {
	h := uint32(2166136261) // FNV-1a
	for i := range len(term) {
		h = (h ^ uint32(term[i])) * 16777619
	}
	return h
}

func newView(ns string) *view {
	return &view{ns: ns, items: map[string]*item{}, slow: make(chan struct{}, 1)}
}

func (v *view) wasRead() bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.read
}

func (it *item) has(term uint32) bool {
	_, ok := slices.BinarySearch(it.terms, term)
	return ok
}

func (s *Store) view(ns string) *view {
	s.mu.Lock()
	defer s.mu.Unlock()
	v := s.views[ns]
	if v == nil {
		v = newView(ns)
		v.elem = s.order.PushFront(v)
		s.views[ns] = v
	}
	s.order.MoveToFront(v.elem)
	return v
}

// count notes the size of a view, whose mu the caller holds, and lets go of
// others that are too much.
func (s *Store) count(v *view) {
	size := v.bytes + 500
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.views[v.ns] != v {
		return
	}
	s.held += size - v.size
	v.size = size
	for s.held > s.opts.Cache {
		last := s.order.Back().Value.(*view)
		if last == v {
			break // One scope may be larger than the cache.
		}
		s.dropLocked(last)
	}
}

func (s *Store) dropLocked(v *view) {
	delete(s.views, v.ns)
	s.order.Remove(v.elem)
	s.held -= v.size
}

// dropView lets go of what the store holds of a scope.
func (s *Store) dropView(ns string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if v := s.views[ns]; v != nil {
		s.dropLocked(v)
	}
}

// Rebuild drops what the store holds in memory, so that the next searches
// read the database anew. It is needed only after the database was replaced,
// such as by a backup, while the store was open.
func (s *Store) Rebuild(context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	clear(s.views)
	s.order.Init()
	s.held = 0
	return nil
}

// opened is a scope whose view is being read.
type opened struct {
	*view
	scope Scope
	ns    string
}

// refresh reads what changed in the scopes since their views last did, in
// one statement. Several may do so at once: the latest wins.
func (s *Store) refresh(ctx context.Context, views []opened) error {
	for _, v := range views {
		if v.wasRead() {
			continue
		}
		select {
		case v.slow <- struct{}{}:
		case <-ctx.Done():
			return ctx.Err()
		}
		if v.wasRead() {
			<-v.slow // Another search did it meanwhile.
			continue
		}
		defer func() { <-v.slow }()
	}
	type row struct {
		N            int
		Seq, Cleared int64
		Name         string
		factRow
		Vector []byte
	}
	vector := "NULL" // They are large.
	if s.opts.Embedder != nil {
		vector = "f.vector"
	}
	var parts []string
	args := cask.Args{}
	for i, v := range views {
		v.mu.Lock()
		seq := v.seq
		v.mu.Unlock()
		n := strconv.Itoa(i)
		// One row at least, if the scope exists.
		parts = append(parts, `SELECT `+n+` AS n, s.seq, s.cleared, COALESCE(f.name, '') AS name, COALESCE(f.version, 0) AS version, f.data, COALESCE(f.updated, 0) AS updated, `+vector+` AS vector
FROM `+s.scopes+` s LEFT JOIN `+s.facts+` f ON f.scope = s.id AND f.changed > @seq`+n+` WHERE s.name = @scope`+n)
		args["scope"+n], args["seq"+n] = v.ns, seq
	}
	rows, err := s.db.List[row](ctx, strings.Join(parts, "\nUNION ALL "), args)
	if err != nil {
		return err
	}
	of := make([][]row, len(views))
	for _, r := range rows {
		of[r.N] = append(of[r.N], r)
	}
	tag := s.tag()
	for i, v := range views {
		v.mu.Lock()
		v.read = true
		// The rows have all changes since a point that the view has reached,
		// so they bring it up to date, unless it is further already.
		if rows := of[i]; len(rows) > 0 && rows[0].Seq > v.seq {
			if rows[0].Cleared > v.seq {
				clear(v.items)
				v.bytes = 0
			}
			v.seq = rows[0].Seq
			for _, r := range rows {
				v.remove(r.Name)
				if r.Data == nil {
					continue
				}
				e, ok := r.entry(v.scope, r.Name)
				if !ok || check(v.ns, e.Fact) != nil {
					continue // Inspect reports it.
				}
				it := &item{Entry: e, vector: decodeVector(tag, r.Vector)}
				for _, t := range lore.Terms(e.Key + "\n" + e.Text) {
					it.terms = append(it.terms, termID(t))
				}
				slices.Sort(it.terms)
				it.terms = slices.Clip(it.terms)
				v.put(it)
			}
			s.count(v.view)
		}
		v.mu.Unlock()
	}
	return nil
}

// missing returns the facts that have no vector yet.
func (v *view) missing(now time.Time) []*item {
	v.mu.Lock()
	defer v.mu.Unlock()
	var out []*item
	for _, it := range v.items {
		if it.vector == nil && !it.expired(now) {
			out = append(out, it)
		}
	}
	return out
}

// embedBatch is how many texts one call of the embedder gets.
const embedBatch = 64

// embed makes the vectors that the view lacks and keeps them with their
// facts. Two processes may make the same one, which does no harm.
func (s *Store) embed(ctx context.Context, v *view, ns string) error {
	if len(v.missing(s.opts.Now())) == 0 {
		return nil
	}
	select {
	case v.slow <- struct{}{}:
		defer func() { <-v.slow }()
	case <-ctx.Done():
		return ctx.Err()
	}
	missing := v.missing(s.opts.Now()) // Now that others are done.
	// In order, so that two processes do not wait for each other.
	slices.SortFunc(missing, func(a, b *item) int { return cmp.Compare(a.Key, b.Key) })
	tag := s.tag()
	for batch := range slices.Chunk(missing, embedBatch) {
		texts := make([]string, len(batch))
		for i, it := range batch {
			texts[i] = it.Text
		}
		vectors, err := s.vectors(ctx, texts)
		if err != nil {
			return err
		}
		if err := s.db.Tx(ctx, func(ctx context.Context) error {
			for i, it := range batch {
				if _, err := s.db.Exec(ctx, `UPDATE `+s.facts+` SET vector = @vector WHERE scope = `+s.scopeID()+` AND name = @name AND version = @version AND data IS NOT NULL`,
					cask.Args{"vector": encodeVector(tag, vectors[i]), "scope": ns, "name": it.Key, "version": it.Version}); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return err
		}
		v.mu.Lock()
		for i, it := range batch {
			if v.items[it.Key] == it { // Else it changed.
				with := *it
				with.vector = vectors[i]
				v.put(&with)
			}
		}
		s.count(v)
		v.mu.Unlock()
	}
	return nil
}

// vectors embeds texts.
func (s *Store) vectors(ctx context.Context, texts []string) ([][]int8, error) {
	vecs, err := s.opts.Embedder.Embed(ctx, texts)
	if err != nil {
		return nil, fmt.Errorf("amber: embed: %w", err)
	}
	if len(vecs) != len(texts) {
		return nil, fmt.Errorf("amber: embedder returned %d vectors for %d texts", len(vecs), len(texts))
	}
	out := make([][]int8, len(vecs))
	for i, v := range vecs {
		q, ok := quantize(v)
		if !ok {
			return nil, errors.New("amber: embedder returned a zero or non-finite vector")
		}
		out[i] = q
	}
	return out, nil
}

func (e Entry) expired(now time.Time) bool { return !e.Expires.IsZero() && !now.Before(e.Expires) }

// Snapshot is what a principal may see in some scopes at one moment. Lists
// and searches of it do not read the database again. It is safe for
// concurrent use.
type Snapshot struct {
	store     *Store
	principal string
	items     map[Scope][]*item
}

// Snapshot reads scopes for principal, a trusted identity from the host, in
// one statement. Use it to list and search the same scopes together.
func (s *Store) Snapshot(ctx context.Context, principal string, scopes ...Scope) (*Snapshot, error) {
	return s.snapshot(ctx, principal, scopes, s.opts.Embedder != nil)
}

func (s *Store) snapshot(ctx context.Context, principal string, scopes []Scope, vectors bool) (*Snapshot, error) {
	if !valid(principal) || principal == lore.Public || len(scopes) == 0 {
		return nil, ErrInvalid
	}
	out := &Snapshot{store: s, principal: principal, items: map[Scope][]*item{}}
	var views []opened
	for _, sc := range scopes {
		ns, err := sc.Namespace()
		if err != nil {
			return nil, err
		}
		if _, twice := out.items[sc]; !twice {
			out.items[sc] = nil
			views = append(views, opened{scope: sc, ns: ns})
		}
	}
	// In order, so that two snapshots do not wait for each other.
	slices.SortFunc(views, func(a, b opened) int { return cmp.Compare(a.ns, b.ns) })
	for i, v := range views {
		if s.db.TxOf(ctx) == nil {
			views[i].view = s.view(v.ns)
		} else {
			// The caller's transaction may roll back what it sees: read it apart.
			views[i].view = newView(v.ns)
		}
	}
	if err := s.refresh(ctx, views); err != nil {
		return nil, err
	}
	now := s.opts.Now()
	for _, v := range views {
		if vectors {
			if err := s.embed(ctx, v.view, v.ns); err != nil {
				s.report(err)
			}
		}
		v.mu.Lock()
		for _, it := range v.items {
			if slices.Contains(it.Visible, principal) && !it.expired(now) {
				out.items[v.scope] = append(out.items[v.scope], it)
			}
		}
		v.mu.Unlock()
	}
	return out, nil
}

// List returns the facts of a scope, newest first, of the given kinds or of
// all. A scope that is not in the snapshot has none.
func (n *Snapshot) List(sc Scope, kinds ...string) []Entry {
	out := []Entry{}
	for _, it := range n.items[sc] {
		if len(kinds) == 0 || slices.Contains(kinds, it.Kind) {
			out = append(out, it.Entry)
		}
	}
	slices.SortFunc(out, newest)
	return out
}

func (s *Store) report(err error) {
	if s.opts.OnError != nil {
		s.opts.OnError(err)
	}
}

// Query is a search for [Store.Search].
type Query struct {
	// Scopes are searched together. Required.
	Scopes []Scope
	// Principal is who asks, a trusted identity from the host. Required.
	Principal string
	// Text is what to look for: words or a whole question. Required.
	Text string
	// Kinds keeps only facts of these kinds, and Except leaves some out.
	Kinds, Except []string
	// Limit is the most facts to return, 10 when zero.
	Limit int
	// Budget is the most Unicode code points of text to return. A fact that
	// does not fit is left out, not cut. Zero is no limit.
	Budget int
}

// Hit is a fact found by [Store.Search]. Score orders the hits of one search
// and means nothing across searches.
type Hit struct {
	Entry
	Score float64
}

// Search returns the facts that bear on a text, best first. A fact need not
// hold every word of it: rare words count more than common ones, and facts
// far behind the best one are left out. With an Embedder it also finds facts
// of similar meaning. Key counts as text.
func (s *Store) Search(ctx context.Context, q Query) ([]Hit, error) {
	if !q.valid() {
		return nil, ErrInvalid
	}
	n, err := s.Snapshot(ctx, q.Principal, q.Scopes...)
	if err != nil {
		return nil, err
	}
	return n.Search(ctx, q)
}

func (q Query) valid() bool { return valid(q.Text) && q.Limit >= 0 && q.Budget >= 0 }

// Search is [Store.Search] in the snapshot. Without Query.Scopes it searches
// all of it, and others than the snapshot's have no facts. Query.Principal
// may be empty, and is otherwise that of the snapshot. Only the Embedder, if
// there is one, is asked again.
func (n *Snapshot) Search(ctx context.Context, q Query) ([]Hit, error) {
	if !q.valid() || q.Principal != "" && q.Principal != n.principal {
		return nil, ErrInvalid
	}
	s := n.store
	var items []*item
	for sc, l := range n.items {
		if len(q.Scopes) > 0 && !slices.Contains(q.Scopes, sc) {
			continue
		}
		for _, it := range l {
			if (len(q.Kinds) == 0 || slices.Contains(q.Kinds, it.Kind)) && !slices.Contains(q.Except, it.Kind) {
				items = append(items, it)
			}
		}
	}
	if len(items) == 0 {
		return nil, nil
	}
	var vector []int8
	if s.opts.Embedder != nil {
		vecs, err := s.vectors(ctx, []string{q.Text})
		if err != nil {
			s.report(err)
		} else {
			vector = vecs[0]
		}
	}
	hits := rank(items, queryTerms(q.Text), vector, s.opts.MinSimilarity)
	limit, budget := cmp.Or(q.Limit, 10), q.Budget
	var out []Hit
	for _, h := range hits {
		if len(out) == limit {
			break
		}
		if q.Budget > 0 {
			n := utf8.RuneCountInString(h.Text)
			if n > budget {
				continue
			}
			budget -= n
		}
		out = append(out, h)
	}
	return out, nil
}

// Recall returns the facts of one scope that bear on query, best first,
// until budget Unicode code points are used up. The last one may be cut.
// Use [Store.Search] for several scopes, kinds and whole facts.
func (s *Store) Recall(ctx context.Context, sc Scope, principal, query string, budget int) ([]Fragment, error) {
	if budget < 1 {
		return nil, ErrInvalid
	}
	hits, err := s.Search(ctx, Query{Scopes: []Scope{sc}, Principal: principal, Text: query, Limit: math.MaxInt})
	if err != nil {
		return nil, err
	}
	var out []Fragment
	for _, h := range hits {
		text := []rune(h.Text)
		text = text[:min(len(text), budget)]
		out = append(out, Fragment{sc, h.Key, h.Source, string(text), h.Version})
		if budget -= len(text); budget == 0 {
			break
		}
	}
	return out, nil
}

// cutoff is the share of the best word score below which a fact that shares
// words with the query is taken for a coincidence.
const cutoff = 0.35

// rank scores items by the words they share with the query, each weighted by
// how rare it is among items, and by similarity, and fuses the two rankings.
func rank(items []*item, words []string, vector []int8, least float64) []Hit {
	terms := make([]uint32, len(words))
	weight := make([]float64, len(words))
	for i, w := range words {
		terms[i] = termID(w)
		n := 0.0
		for _, it := range items {
			if it.has(terms[i]) {
				n++
			}
		}
		weight[i] = math.Log(1 + (float64(len(items))-n+0.5)/(n+0.5))
	}
	type scored struct {
		it    *item
		score float64
	}
	order := func(list []scored) {
		slices.SortFunc(list, func(a, b scored) int {
			return cmp.Or(cmp.Compare(b.score, a.score), newest(a.it.Entry, b.it.Entry))
		})
	}
	var shared, near []scored
	best := 0.0
	for _, it := range items {
		sum := 0.0
		for i, t := range terms {
			if it.has(t) {
				sum += weight[i]
			}
		}
		if sum > 0 {
			shared = append(shared, scored{it, sum})
			best = max(best, sum)
		}
		if vector != nil && len(it.vector) == len(vector) {
			if sim := similarity(vector, it.vector); sim >= least {
				near = append(near, scored{it, sim})
			}
		}
	}
	shared = slices.DeleteFunc(shared, func(x scored) bool { return x.score < cutoff*best })
	order(shared)
	order(near)
	// Reciprocal rank fusion.
	total := map[*item]float64{}
	for _, list := range [][]scored{shared, near} {
		for i, x := range list {
			total[x.it] += 1 / float64(60+i+1)
		}
	}
	out := make([]Hit, 0, len(total))
	for it, score := range total {
		out = append(out, Hit{it.Entry, score})
	}
	slices.SortFunc(out, func(a, b Hit) int { return cmp.Or(cmp.Compare(b.Score, a.Score), newest(a.Entry, b.Entry)) })
	return out
}

// newest orders entries by time, the latest first, then by name.
func newest(a, b Entry) int {
	return cmp.Or(b.Updated.Compare(a.Updated), cmp.Compare(a.Scope.Kind, b.Scope.Kind), cmp.Compare(a.Scope.ID, b.Scope.ID), cmp.Compare(a.Key, b.Key))
}

// queryTerms returns the terms of a query that say what it is about. Chinese
// and Japanese text has no spaces, so its pairs of characters stand for words.
func queryTerms(text string) []string {
	var terms, single []string
	seen := map[string]bool{}
	for _, t := range lore.Tokenize(text) {
		if seen[t.Term] {
			continue
		}
		seen[t.Term] = true
		switch t.Kind {
		case lore.Unigram:
			single = append(single, t.Term)
		case lore.Bigram:
			if !commonPair(t.Term) {
				terms = append(terms, t.Term)
			}
		default:
			if !commonWords[t.Term] && (len(t.Term) > 1 || !unicode.IsLetter(rune(t.Term[0]))) {
				terms = append(terms, t.Term)
			}
		}
	}
	if len(terms) == 0 {
		// Nothing but common words: take the query as it is.
		if terms = single; len(terms) == 0 {
			terms = lore.Terms(text)
		}
	}
	return terms
}

func set(words []string) map[string]bool {
	m := map[string]bool{}
	for _, w := range words {
		m[w] = true
	}
	return m
}

// commonWords are in the form lore gives them, such as "doe" for "does".
var commonWords = set(lore.Terms(`a an and any are as at be been but by can could did do does dont for from get had has have
he her his how i if in into is it its just let like make may me might my need no not of on or our please she should
so some than that the their them then there these they this those to up us use using want was we were what when where
which who why will with would you your`))

var commonPairs = set(strings.Fields(`什么 怎么 怎样 如何 为何 应该 应当 可以 能够 能否 是否 可能 需要 想要 我们 你们 他们 咱们 自己 大家
这个 那个 这些 那些 这里 那里 这样 那样 哪个 哪些 一下 一个 一些 一样 帮我 帮忙 告诉 知道 觉得 现在 然后 还有 还是 或者
如果 因为 所以 但是 不过 而且 以及 没有 不是 就是 只是 都是 不要 不能 不用 起来 出来 进行 关于 对于`))

// commonPair reports a pair of characters that carries grammar, not content.
func commonPair(p string) bool {
	if commonPairs[p] || strings.ContainsAny(p, "的了吗呢吧啊呀嘛么请把被") {
		return true
	}
	for _, r := range p {
		if !unicode.Is(unicode.Hiragana, r) {
			return false
		}
	}
	return true
}
