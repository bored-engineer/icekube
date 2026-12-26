package discover

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/bored-engineer/icekube/internal/cloudauth"
	"github.com/bored-engineer/icekube/internal/filter"
)

const (
	// maxParallel bounds the simultaneous searches per source.
	maxParallel = 8
	// maxParallelAccounts is for searches of different accounts, projects or regions, each
	// of which has its own rate limits.
	maxParallelAccounts = 32
)

// searchTimeout keeps one unresponsive region from using up the time of all others.
var searchTimeout = 2 * time.Minute

// scope is a part of a cloud, from a whole provider down to a cluster. Empty fields
// match anything.
type scope struct {
	provider, account, location, name string

	group string // resource group in Azure, where names are only unique within one
}

func (s scope) matches(m cloudauth.Metadata) bool {
	return s.provider == m.Provider &&
		(s.account == "" || strings.EqualFold(s.account, m.Account)) &&
		(s.location == "" || strings.EqualFold(s.location, m.Location)) &&
		(s.name == "" || strings.EqualFold(s.name, m.Name)) &&
		(s.group == "" || strings.EqualFold(s.group, m.ResourceGroup))
}

func (s scope) specificity() int {
	n := 0
	for _, field := range []string{s.provider, s.account, s.location, s.name, s.group} {
		if field != "" {
			n++
		}
	}
	return n
}

func (s scope) String() string {
	var parts []string
	for _, field := range []string{s.provider, s.account, s.location, s.name} {
		if field == "" {
			field = "*"
		}
		parts = append(parts, field)
	}
	if s.group != "" {
		parts = append(parts, "group="+s.group)
	}
	return strings.Join(parts, "/")
}

type failure struct {
	scope scope
	err   error
}

// result has the clusters that were found, and which scopes that covers: a cluster that
// is in none of searched may still exist.
type result struct {
	clusters []cluster
	searched []scope
	failed   []failure
}

func (r *result) fail(s scope, err error) { r.failed = append(r.failed, failure{s, err}) }

func (r *result) add(other result) {
	r.clusters = append(r.clusters, other.clusters...)
	r.searched = append(r.searched, other.searched...)
	r.failed = append(r.failed, other.failed...)
}

// mayStillExist reports whether a known cluster that was not found could be missing only
// because of a failure. What is known about the smallest scope around it counts, and
// success counts more than failure, e.g. if two sources cover the same account.
func (r *result) mayStillExist(m cloudauth.Metadata) bool {
	failed, searched := 0, 0
	for _, f := range r.failed {
		if m.Provider == "" || f.scope.matches(m) {
			failed = max(failed, f.scope.specificity())
		}
	}
	for _, s := range r.searched {
		if s.matches(m) {
			searched = max(searched, s.specificity())
		}
	}
	return failed > searched
}

func limit(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeoutCause(ctx, searchTimeout, errors.New("search took too long"))
}

// parallel calls search for each item, regardless of failures of the others.
func parallel[T any](ctx context.Context, atOnce int, items []T, search func(context.Context, T) result) result {
	var all result
	for _, r := range each(ctx, atOnce, items, search) {
		all.add(r)
	}
	return all
}

// each calls fn for each item with a limited time, and returns the results in order.
func each[T, R any](ctx context.Context, atOnce int, items []T, fn func(context.Context, T) R) []R {
	results := make([]R, len(items))
	slots := make(chan struct{}, atOnce)
	var wg sync.WaitGroup
	for i, item := range items {
		wg.Go(func() {
			slots <- struct{}{}
			defer func() { <-slots }()
			ctx, cancel := limit(ctx)
			defer cancel()
			results[i] = fn(ctx, item)
		})
	}
	wg.Wait()
	return results
}

// selectAccounts returns the IDs of the accounts that the filter selects. If it needs
// details that are not known yet, lookup adds them. Accounts for which that fails are
// neither searched nor forgotten.
func selectAccounts(ctx context.Context, accounts []filter.Account, f *filter.Accounts, lookup func(context.Context, *filter.Account) error) ([]string, result) {
	type decision struct {
		selected bool
		err      error
	}
	decisions := each(ctx, maxParallel, accounts, func(ctx context.Context, a filter.Account) decision {
		if lookup != nil {
			if err := lookup(ctx, &a); err != nil {
				return decision{err: err}
			}
		}
		selected, err := f.Match(a)
		return decision{selected, err}
	})
	var ids []string
	var out result
	for i, d := range decisions {
		if d.err != nil {
			out.fail(scope{provider: accounts[i].Provider, account: accounts[i].ID}, d.err)
		} else if d.selected {
			ids = append(ids, accounts[i].ID)
		}
	}
	return ids, out
}
