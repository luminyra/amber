package amber

import (
	"context"

	"encoding/json"

	"slices"
	"strconv"
	"time"

	"github.com/luminyra/lore"
)

// Rebuild replaces the disposable index as a unit. Recall also flushes pending changes.
func (s *Store) Rebuild(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.rebuild(ctx)
}

func (s *Store) rebuild(ctx context.Context) error {
	idx, err := lore.New(lore.Options{Store: lore.NewMemStore()})
	if err != nil {
		return err
	}
	rows, err := s.db.Pool().QueryContext(ctx, "SELECT scope,name,version,data FROM facts WHERE data IS NOT NULL")
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var ns, key string
		var version int64
		var data []byte
		if err := rows.Scan(&ns, &key, &version, &data); err != nil {
			return err
		}
		var f Fact
		if json.Unmarshal(data, &f) != nil || key != f.Key {
			continue
		}
		d, err := document(ns, f, version)
		if err != nil {
			continue
		}
		if err := idx.Upsert(ctx, d); err != nil {
			return err
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	s.index = idx
	for i := range s.shards {
		s.shards[i].cache = make(map[string][]candidate)
		s.shards[i].dirty = make(map[string]map[string]bool)
	}
	return nil
}

// Recall accepts a trusted identity from the host. Budget counts Unicode code points.
func (s *Store) Recall(ctx context.Context, sc Scope, principal, query string, budget int) ([]Fragment, error) {
	ns, err := sc.Namespace()
	if err != nil || !valid(principal) || principal == lore.Public || !valid(query) || budget < 1 {
		return nil, ErrInvalid
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	part := s.partition(ns)
	part.Lock()
	defer part.Unlock()
	if err := s.flush(ctx, part, ns); err != nil {
		return nil, err
	}
	key := ns + "/" + hash([]string{ns, principal, query})
	ids, ok := part.cache[key]
	if !ok {
		hits, err := s.index.Search(ctx, lore.Query{Namespaces: []string{ns}, Principals: []string{principal}, Text: query, Limit: lore.MaxLimit})
		if err != nil {
			return nil, err
		}
		for _, h := range hits {
			m := h.Document.Metadata
			v, err := strconv.ParseInt(m["version"], 10, 64)
			if err != nil {
				return nil, err
			}
			ids = append(ids, candidate{h.Document.Namespace, m["key"], v})
		}
		if len(part.cache) >= 8 {
			clear(part.cache)
		}
		part.cache[key] = ids
	}
	var out []Fragment
	for batch := range slices.Chunk(ids, 32) {
		keys := make([]string, 0, len(batch))
		for _, id := range batch {
			if id.Namespace == ns {
				keys = append(keys, id.Key)
			}
		}
		records, err := s.load(ctx, ns, keys)
		if err != nil {
			return nil, err
		}
		for _, id := range batch {
			r, ok := records[id.Key]
			if !ok || id.Namespace != ns || r.version != id.Version {
				continue
			}
			f := r.fact
			if !slices.Contains(f.Visible, principal) || (!f.Expires.IsZero() && !time.Now().Before(f.Expires)) {
				continue
			}
			text := []rune(f.Text)
			text = text[:min(len(text), budget)]
			out = append(out, Fragment{sc, f.Key, f.Source, string(text), id.Version})
			budget -= len(text)
			if budget == 0 {
				return out, nil
			}
		}
	}
	return out, nil
}
