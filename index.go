package amber

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"strconv"
	"strings"
	"sync"

	"github.com/luminyra/cask"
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

// row is a stored fact or candidate.
type row struct {
	Name    string
	Version int64
	Data    []byte
}

// Load one bounded group and keep ranking decisions separate from SQL order.
func (s *Store) load(ctx context.Context, ns string, keys []string) (map[string]record, error) {
	out := make(map[string]record, len(keys))
	encoded, err := json.Marshal(keys)
	if err != nil {
		return nil, err
	}
	rows := s.db.All[row](ctx, `SELECT name,version,data FROM facts WHERE scope=@scope AND name IN (SELECT value FROM json_each(@names)) AND data IS NOT NULL`,
		cask.Args{"scope": ns, "names": string(encoded)})
	for x, err := range rows {
		if err != nil {
			return nil, err
		}
		r := record{version: x.Version}
		if json.Unmarshal(x.Data, &r.fact) != nil || r.fact.Key != x.Name {
			continue
		}
		out[x.Name] = r
	}
	return out, nil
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
	type entry struct {
		row
		Scope   string
		Pending bool
	}
	var out []InvalidRecord
	for x, err := range s.db.All[entry](ctx, `SELECT scope,name,version,data,0 AS pending FROM facts WHERE data IS NOT NULL UNION ALL SELECT scope,name,version,candidate,1 FROM events WHERE candidate IS NOT NULL`) {
		if err != nil {
			return nil, err
		}
		var f Fact
		decode := json.Unmarshal(x.Data, &f)
		if _, err := document(x.Scope, f, x.Version); err != nil || decode != nil || x.Name != f.Key {
			out = append(out, InvalidRecord{x.Scope, x.Name, x.Version, x.Pending})
		}
	}
	return out, nil
}
