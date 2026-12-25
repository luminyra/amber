package amber

import (
	"cmp"
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/luminyra/cask"
	"github.com/luminyra/lore"
)

// maxViews bounds how many scopes a store keeps in memory.
const maxViews = 256

// view is the copy of one scope that searches run on.
type view struct {
	mu    sync.Mutex
	seq   int64 // the last change it holds
	items map[string]*item
}

// item is one version of a fact. It does not change once it is in a view.
type item struct {
	Entry
	terms  map[string]bool
	vector []float32
}

func (s *Store) view(ns string) *view {
	s.mu.Lock()
	defer s.mu.Unlock()
	v := s.views[ns]
	if v == nil {
		if len(s.views) >= maxViews {
			for k := range s.views { // any of them; it is read again when needed
				delete(s.views, k)
				break
			}
		}
		v = &view{items: map[string]*item{}}
		s.views[ns] = v
	}
	return v
}

// Rebuild drops what the store holds in memory, so that the next searches
// read the database anew. It is needed only after the database was replaced,
// such as by a backup, while the store was open.
func (s *Store) Rebuild(context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	clear(s.views)
	return nil
}

// refresh reads what changed in the scope since the view last did.
func (s *Store) refresh(ctx context.Context, v *view, sc Scope, ns string) error {
	type row struct {
		Name    string
		Changed int64
		factRow
		Vector []byte
		Model  string
	}
	columns := "name, changed, version, data, updated, model, "
	if s.opts.Embedder != nil {
		columns += "vector"
	} else {
		columns += "NULL AS vector" // They are large.
	}
	rows, err := s.db.List[row](ctx, `SELECT `+columns+` FROM `+s.facts+` WHERE scope = @scope AND changed > @seq`, cask.Args{"scope": ns, "seq": v.seq})
	if err != nil {
		return err
	}
	for _, r := range rows {
		v.seq = max(v.seq, r.Changed)
		delete(v.items, r.Name)
		if r.Data == nil {
			continue
		}
		e, ok := r.entry(sc)
		if !ok || e.Key != r.Name || check(ns, e.Fact) != nil {
			continue // Inspect reports it.
		}
		it := &item{Entry: e, terms: map[string]bool{}}
		for _, t := range lore.Terms(e.Key + "\n" + e.Text) {
			it.terms[t] = true
		}
		if r.Model == s.opts.Model {
			it.vector = decodeVector(r.Vector)
		}
		v.items[r.Name] = it
	}
	return nil
}

// embedBatch is how many texts one call of the embedder gets.
const embedBatch = 64

// embed makes the vectors that the view lacks and keeps them with their
// facts. Two processes may make the same one, which does no harm.
func (s *Store) embed(ctx context.Context, v *view, ns string) error {
	var missing []*item
	for _, it := range v.items {
		if it.vector == nil && !it.expired(s.opts.Now()) {
			missing = append(missing, it)
		}
	}
	for batch := range slices.Chunk(missing, embedBatch) {
		texts := make([]string, len(batch))
		for i, it := range batch {
			texts[i] = it.Text
		}
		vectors, err := s.vectors(ctx, texts)
		if err != nil {
			return err
		}
		for i, it := range batch {
			with := *it
			with.vector = vectors[i]
			v.items[it.Key] = &with
			if _, err := s.db.Exec(ctx, `UPDATE `+s.facts+` SET vector = @vector, model = @model WHERE scope = @scope AND name = @name AND version = @version AND data IS NOT NULL`,
				cask.Args{"vector": encodeVector(vectors[i]), "model": s.opts.Model, "scope": ns, "name": it.Key, "version": it.Version}); err != nil {
				return err
			}
		}
	}
	return nil
}

// vectors embeds texts and scales the vectors to length 1.
func (s *Store) vectors(ctx context.Context, texts []string) ([][]float32, error) {
	out, err := s.opts.Embedder.Embed(ctx, texts)
	if err != nil {
		return nil, fmt.Errorf("amber: embed: %w", err)
	}
	if len(out) != len(texts) {
		return nil, fmt.Errorf("amber: embedder returned %d vectors for %d texts", len(out), len(texts))
	}
	units := make([][]float32, len(out))
	for i, vec := range out {
		norm := math.Sqrt(dot(vec, vec))
		if norm == 0 || math.IsNaN(norm) || math.IsInf(norm, 0) {
			return nil, fmt.Errorf("amber: embedder returned a zero or non-finite vector")
		}
		units[i] = make([]float32, len(vec))
		for j, x := range vec {
			units[i][j] = float32(float64(x) / norm)
		}
	}
	return units, nil
}

func (e Entry) expired(now time.Time) bool { return !e.Expires.IsZero() && !now.Before(e.Expires) }

// visible returns the facts of a scope that principal may see now.
func (s *Store) visible(ctx context.Context, sc Scope, principal string, kinds, except []string, vectors bool) ([]*item, error) {
	ns, err := sc.Namespace()
	if err != nil {
		return nil, err
	}
	v := &view{items: map[string]*item{}}
	if s.db.TxOf(ctx) == nil {
		v = s.view(ns)
	} // Else the caller's transaction may roll back what it sees: read it apart.
	v.mu.Lock()
	defer v.mu.Unlock()
	if err := s.refresh(ctx, v, sc, ns); err != nil {
		return nil, err
	}
	if vectors {
		if err := s.embed(ctx, v, ns); err != nil {
			s.report(err)
		}
	}
	now := s.opts.Now()
	var out []*item
	for _, it := range v.items {
		if slices.Contains(it.Visible, principal) && !it.expired(now) &&
			(len(kinds) == 0 || slices.Contains(kinds, it.Kind)) && !slices.Contains(except, it.Kind) {
			out = append(out, it)
		}
	}
	return out, nil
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
	if len(q.Scopes) == 0 || !valid(q.Principal) || q.Principal == lore.Public || !valid(q.Text) || q.Limit < 0 || q.Budget < 0 {
		return nil, ErrInvalid
	}
	var items []*item
	for _, sc := range q.Scopes {
		found, err := s.visible(ctx, sc, q.Principal, q.Kinds, q.Except, s.opts.Embedder != nil)
		if err != nil {
			return nil, err
		}
		items = append(items, found...)
	}
	if len(items) == 0 {
		return nil, nil
	}
	var vector []float32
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
func rank(items []*item, terms []string, vector []float32, least float64) []Hit {
	weight := make(map[string]float64, len(terms))
	for _, t := range terms {
		n := 0.0
		for _, it := range items {
			if it.terms[t] {
				n++
			}
		}
		weight[t] = math.Log(1 + (float64(len(items))-n+0.5)/(n+0.5))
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
	var words, near []scored
	best := 0.0
	for _, it := range items {
		sum := 0.0
		for _, t := range terms {
			if it.terms[t] {
				sum += weight[t]
			}
		}
		if sum > 0 {
			words = append(words, scored{it, sum})
			best = max(best, sum)
		}
		if vector != nil && len(it.vector) == len(vector) {
			if sim := dot(vector, it.vector); sim >= least {
				near = append(near, scored{it, sim})
			}
		}
	}
	words = slices.DeleteFunc(words, func(x scored) bool { return x.score < cutoff*best })
	order(words)
	order(near)
	// Reciprocal rank fusion.
	total := map[*item]float64{}
	for _, list := range [][]scored{words, near} {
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

func dot(a, b []float32) float64 {
	var sum float64
	for i := range a {
		sum += float64(a[i]) * float64(b[i])
	}
	return sum
}

func encodeVector(v []float32) []byte {
	b := make([]byte, 4*len(v))
	for i, x := range v {
		binary.LittleEndian.PutUint32(b[4*i:], math.Float32bits(x))
	}
	return b
}

func decodeVector(b []byte) []float32 {
	if len(b) == 0 {
		return nil
	}
	v := make([]float32, len(b)/4)
	for i := range v {
		v[i] = math.Float32frombits(binary.LittleEndian.Uint32(b[4*i:]))
	}
	return v
}
