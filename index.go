package amber

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"strconv"
	"strings"
	"sync"

	"github.com/luminyra/lore"
)

// Bound the number of locks and cached queries even for abandoned scopes.
type shard struct {
	sync.Mutex
	dirty map[string]map[string]bool
	cache map[string][]candidate
}

func (s *Store) partition(ns string) *shard {
	return &s.shards[sha256.Sum256([]byte(ns))[0]%64]
}
func (p *shard) mark(ns, key string) {
	if p.dirty[ns] == nil {
		p.dirty[ns] = make(map[string]bool)
	}
	p.dirty[ns][key] = true
	for k := range p.cache {
		if strings.HasPrefix(k, ns+"/") {
			delete(p.cache, k)
		}
	}
}

func document(ns string, f Fact, v int64) (lore.Document, error) {
	if !valid(f.Key) || !valid(f.Source) || !valid(f.Text) || len(f.Visible) == 0 {
		return lore.Document{}, ErrInvalid
	}
	for _, reader := range f.Visible {
		if !valid(reader) || reader == lore.Public {
			return lore.Document{}, ErrInvalid
		}
	}
	d := lore.Document{Namespace: ns, ID: hash(f.Key), Text: f.Text, Access: f.Visible, ExpiresAt: f.Expires, Metadata: map[string]string{"version": strconv.FormatInt(v, 10), "key": f.Key}}
	if d.Validate() != nil {
		return lore.Document{}, ErrInvalid
	}
	return d, nil
}

type record struct {
	fact    Fact
	version int64
}

// Load one bounded group and keep ranking decisions separate from SQL order.
func (s *Store) load(ctx context.Context, ns string, keys []string) (map[string]record, error) {
	out := make(map[string]record, len(keys))
	encoded, err := json.Marshal(keys)
	if err != nil {
		return nil, err
	}
	rows, err := s.db.Pool().QueryContext(ctx, `SELECT name,version,data FROM facts WHERE scope=? AND name IN (SELECT value FROM json_each(?)) AND data IS NOT NULL`, ns, string(encoded))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var key string
		var data []byte
		var r record
		if err := rows.Scan(&key, &r.version, &data); err != nil {
			return nil, err
		}
		if json.Unmarshal(data, &r.fact) != nil || r.fact.Key != key {
			continue
		}
		out[key] = r
	}
	return out, rows.Err()
}

func (s *Store) flush(ctx context.Context, p *shard, ns string) error {
	dirty := p.dirty[ns]
	for len(dirty) > 0 {
		keys := make([]string, 0, 64)
		for k := range dirty {
			keys = append(keys, k)
			if len(keys) == cap(keys) {
				break
			}
		}
		records, err := s.load(ctx, ns, keys)
		if err != nil {
			return err
		}
		for _, key := range keys {
			r := records[key]
			d, err := document(ns, r.fact, r.version)
			if err == nil {
				err = s.index.Upsert(ctx, d)
			} else {
				_, err = s.index.Delete(ctx, ns, hash(key))
			}
			if err != nil {
				return err
			}
			delete(dirty, key)
		}
	}
	delete(p.dirty, ns)
	return nil
}

// InvalidRecord identifies quarantined rows without returning their text.
type InvalidRecord struct {
	Namespace, Key string
	Version        int64
	Pending        bool
}

// Inspect scans legacy facts and candidates without changing the SQLite source.
func (s *Store) Inspect(ctx context.Context) ([]InvalidRecord, error) {
	rows, err := s.db.Pool().QueryContext(ctx, `SELECT scope,name,version,data,0 FROM facts WHERE data IS NOT NULL UNION ALL SELECT scope,name,version,candidate,1 FROM events WHERE candidate IS NOT NULL`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []InvalidRecord
	for rows.Next() {
		var x InvalidRecord
		var data []byte
		var f Fact
		if err := rows.Scan(&x.Namespace, &x.Key, &x.Version, &data, &x.Pending); err != nil {
			return nil, err
		}
		decode := json.Unmarshal(data, &f)
		if _, err := document(x.Namespace, f, x.Version); err != nil || decode != nil || x.Key != f.Key {
			out = append(out, x)
		}
	}
	return out, rows.Err()
}
