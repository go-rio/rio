package rio

import (
	"fmt"
	"runtime"
	"sync"
	"time"
	"weak"
)

// queryCacheOp is the terminal method a cached shape was rendered for.
type queryCacheOp uint8

const (
	queryCacheAll queryCacheOp = iota
	queryCacheFirst
	queryCacheSole
	queryCacheRows
	queryCacheCount
	queryCacheExists
	queryCachePluck
	queryCacheAggregate
	queryCacheFind
)

// queryCacheKey identifies one rendered shape. The grammar is held weakly so
// a package-level Must query never pins a closed handle's grammar.
type queryCacheKey struct {
	grammar             weak.Pointer[grammar]
	op                  queryCacheOp
	limitSet, offsetSet bool
	column              string
}

// queryCache memoizes a Must query's rendered SQL per executing grammar and
// terminal method; a nil cache disables memoization.
type queryCache struct {
	entries sync.Map
}

func (c *queryCache) load(key queryCacheKey, d Dialect, s *queryState, execArgs []any) (*cachedQuery, []any, bool, error) {
	if c == nil || hasExpandableExecArg(execArgs) || s.limit < 0 || s.offset < 0 {
		return nil, nil, false, nil
	}
	key.limitSet, key.offsetSet = s.limitSet, s.offsetSet
	v, ok := c.entries.Load(key)
	if !ok {
		return nil, nil, false, nil
	}
	entry := v.(*cachedQuery)
	args, err := entry.bind(d, key.op, s, execArgs)
	return entry, args, true, err
}

func (c *queryCache) store(
	key queryCacheKey,
	g *grammar,
	p *plan,
	original *queryState,
	execArgs []any,
	sqlText string,
	args []any,
) (string, []any, error) {
	if c == nil || hasExpandableExecArg(execArgs) {
		return sqlText, args, nil
	}
	d := g.d
	entry, ok := newCachedQuery(d, p, original, execArgs, sqlText, args)
	if !ok {
		return sqlText, args, nil
	}
	key.limitSet, key.offsetSet = original.limitSet, original.offsetSet
	actual, loaded := c.entries.LoadOrStore(key, entry)
	if !loaded {
		// The first store arms a cleanup that drops the entry when the grammar
		// is collected; it holds the cache weakly so handles never pin a Query.
		cache := weak.Make(c)
		runtime.AddCleanup(g, func(k queryCacheKey) {
			if qc := cache.Value(); qc != nil {
				qc.entries.Delete(k)
			}
		}, key)
		return sqlText, args, nil
	}
	winner := actual.(*cachedQuery)
	bound, err := winner.bind(d, key.op, original, execArgs)
	return winner.sql, bound, err
}

// cachedDeferred is one deferred-argument clause; bind names it when the
// execution arguments run short.
type cachedDeferred struct {
	end    int
	clause string
	expr   string
}

// cachedQuery stores a scalar SQL shape and its deferred-argument positions.
type cachedQuery struct {
	sql             string
	args            []any
	execPos         []int
	missing         []cachedDeferred
	plan            *plan
	execCount       int
	hasIdentityArgs bool
}

func newCachedQuery(
	d Dialect,
	p *plan,
	s *queryState,
	execArgs []any,
	sqlText string,
	args []any,
) (*cachedQuery, bool) {
	if s.after != nil || s.before != nil {
		// The cursor's values change every page; the shape is not stable.
		return nil, false
	}
	positions := make([]int, len(execArgs))
	var missing []cachedDeferred
	execIndex := 0
	argIndex := 0
	if s.keyed {
		// The primary-key predicate renders first and binds the leading
		// execution arguments.
		for range p.pks {
			positions[execIndex] = argIndex
			execIndex++
			argIndex++
		}
	}

	staticArgs := func(values []any) bool {
		for _, value := range values {
			if dynamicArg(value) {
				// Inline slices and subqueries may change between executions.
				return false
			}
			if _, ok := value.(*time.Time); ok {
				// Normalization dereferences *time.Time, so its result is not stable.
				return false
			}
			if d.caps().bindBytesAsString {
				if _, ok := value.([]byte); ok {
					return false
				}
				if _, ok := chByteArg(value); ok {
					return false
				}
			}
			argIndex++
		}
		return true
	}
	conditions := func(clause string, conds []cond) bool {
		for _, condition := range conds {
			var holes int
			_, _, _ = rebindCount(d.lexer(), condition.expr, &holes)
			if len(condition.args) != 0 || holes == 0 {
				if !staticArgs(condition.args) {
					return false
				}
				continue
			}
			if execIndex+holes > len(execArgs) {
				return false
			}
			missing = append(missing, cachedDeferred{
				end:    execIndex + holes,
				clause: clause,
				expr:   condition.expr,
			})
			for range holes {
				positions[execIndex] = argIndex
				execIndex++
				argIndex++
			}
		}
		return true
	}

	if s.head.expr != "" && !conditions("Raw", []cond{s.head}) {
		return nil, false
	}
	if !conditions("Where", s.wheres) {
		return nil, false
	}
	// WhereHas leaf conditions bind inline, in render order after Where.
	for i := range s.hasConds {
		for _, w := range s.hasConds[i].rq.wheres {
			if !staticArgs(w.args) {
				return nil, false
			}
		}
	}
	if !conditions("Having", s.havings) {
		return nil, false
	}
	if execIndex != len(execArgs) {
		return nil, false
	}
	// Only integer pagination arguments may follow the deferred slots.
	for ; argIndex < len(args); argIndex++ {
		if _, ok := args[argIndex].(int); !ok {
			return nil, false
		}
	}

	hasIdentityArgs := len(args) == len(execArgs)
	if hasIdentityArgs {
		for i, pos := range positions {
			if pos != i {
				hasIdentityArgs = false
				break
			}
		}
	}
	entry := &cachedQuery{
		sql:             sqlText,
		missing:         missing,
		plan:            p,
		execCount:       len(execArgs),
		hasIdentityArgs: hasIdentityArgs,
	}
	if hasIdentityArgs {
		return entry, true
	}
	entry.args = append([]any(nil), args...)
	entry.execPos = positions
	for _, pos := range positions {
		entry.args[pos] = nil
	}
	return entry, true
}

func (c *cachedQuery) bind(d Dialect, op queryCacheOp, s *queryState, execArgs []any) ([]any, error) {
	if len(execArgs) != c.execCount {
		if len(execArgs) < c.execCount {
			for _, deferred := range c.missing {
				if len(execArgs) < deferred.end {
					return nil, fmt.Errorf(
						"rio: query needs at least %d deferred argument(s), got %d (at %s(%q))",
						deferred.end,
						len(execArgs),
						deferred.clause,
						deferred.expr,
					)
				}
			}
		}
		return nil, fmt.Errorf("rio: query takes %d deferred argument(s), got %d", c.execCount, len(execArgs))
	}
	if c.hasIdentityArgs {
		return normalizeArgs(d, execArgs)
	}
	// Raw.Exists wraps the paged query in a second, fixed LIMIT.
	end := len(c.args)
	limit := s.limit
	if op == queryCacheExists {
		if c.plan == nil {
			end--
		} else {
			limit = min(limit, 1)
		}
	}
	offsetPos := end - 1
	if s.offsetSet {
		end--
	}
	limitPos := end - 1
	changeLimit := s.limitSet && c.args[limitPos] != limit
	changeOffset := s.offsetSet && c.args[offsetPos] != s.offset
	if len(execArgs) == 0 && !changeLimit && !changeOffset {
		return c.args, nil
	}
	normalized, err := normalizeArgs(d, execArgs)
	if err != nil {
		return nil, err
	}
	out := append([]any(nil), c.args...)
	if changeLimit {
		out[limitPos] = limit
	}
	if changeOffset {
		out[offsetPos] = s.offset
	}
	for i, pos := range c.execPos {
		out[pos] = normalized[i]
	}
	return out, nil
}

func hasExpandableExecArg(args []any) bool {
	for _, arg := range args {
		if dynamicArg(arg) {
			return true
		}
	}
	return false
}

func prepareCachedSelect[T any](
	cache *queryCache,
	key queryCacheKey,
	g *grammar,
	original *queryState,
	shape selectShape,
	execArgs []any,
) (*plan, queryState, string, []any, error) {
	entry, args, ok, err := cache.load(key, g.d, original, execArgs)
	if err != nil {
		return nil, queryState{}, "", nil, err
	}
	if ok {
		return entry.plan, *original, entry.sql, args, nil
	}
	p, state, err := prepareQueryState[T](g.d, original, execArgs)
	if err != nil {
		return nil, queryState{}, "", nil, err
	}
	sqlText, args, err := renderSelect(g, p, &state, shape)
	if err != nil {
		return nil, queryState{}, "", nil, err
	}
	sqlText, args, err = cache.store(key, g, p, original, execArgs, sqlText, args)
	return p, state, sqlText, args, err
}
