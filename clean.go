package amber

import (
	"context"

	"github.com/luminyra/cask"
)

// Purge deletes the facts that have expired, with their history, and returns
// how many. Searches do not find them anyway: run it from time to time to
// free the space. Unlike Forget, it does not reserve their keys.
func (s *Store) Purge(ctx context.Context) (int, error) {
	now := s.opts.Now().UnixMicro()
	scopes, err := s.db.List[int64](ctx, `SELECT DISTINCT scope FROM `+s.facts+` WHERE expires > 0 AND expires <= @now`, cask.Args{"now": now})
	if err != nil {
		return 0, err
	}
	total := 0
	for _, id := range scopes {
		n := 0
		err := s.db.Tx(ctx, func(ctx context.Context) error {
			// Writers of the scope wait, as in lock.
			if _, err := s.db.Exec(ctx, `UPDATE `+s.scopes+` SET seq = seq + 1 WHERE id = @id`, cask.Args{"id": id}); err != nil {
				return err
			}
			names, err := s.db.List[string](ctx, `SELECT name FROM `+s.facts+` WHERE scope = @id AND expires > 0 AND expires <= @now`, cask.Args{"id": id, "now": now})
			if err != nil {
				return err
			}
			n = len(names)
			for _, name := range names {
				for _, table := range []string{s.facts, s.revisions, s.events} {
					if _, err := s.db.Exec(ctx, `DELETE FROM `+table+` WHERE scope = @id AND name = @name`, cask.Args{"id": id, "name": name}); err != nil {
						return err
					}
				}
			}
			return nil
		})
		if err != nil {
			return total, err
		}
		total += n
	}
	return total, nil
}

// DeleteScope deletes everything in a scope, such as when a user leaves:
// facts, histories, candidates and reserved keys. What the user contributed
// to other scopes stays.
func (s *Store) DeleteScope(ctx context.Context, sc Scope) error {
	ns, err := sc.Namespace()
	if err != nil {
		return err
	}
	err = s.db.Tx(ctx, func(ctx context.Context) error {
		at, err := s.lock(ctx, ns)
		if err != nil {
			return err
		}
		for _, table := range []string{s.facts, s.revisions, s.events} {
			if _, err := s.db.Exec(ctx, `DELETE FROM `+table+` WHERE scope = @id`, cask.Args{"id": at.ID}); err != nil {
				return err
			}
		}
		// The row stays, to tell other processes.
		_, err = s.db.Exec(ctx, `UPDATE `+s.scopes+` SET cleared = @seq WHERE id = @id`, cask.Args{"seq": at.Seq, "id": at.ID})
		return err
	})
	if err == nil {
		s.dropView(ns)
	}
	return err
}
